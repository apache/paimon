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
import tempfile
import unittest
from copy import deepcopy
from datetime import date
from unittest.mock import patch

from pypaimon import CatalogFactory
from pypaimon.catalog.catalog_exception import ColumnNotExistException
from pypaimon.branch.branch_manager import BranchManager
from pypaimon.catalog.catalog_exception import TableNotExistException
from pypaimon.common.identifier import DEFAULT_MAIN_BRANCH
from pypaimon.common.file_io import FileIO
from pypaimon.common.json_util import JSON
from pypaimon.common.options.core_options import CoreOptions, MergeEngine
from pypaimon.common.options.options import Options
from pypaimon.schema.data_types import (ArrayType, AtomicType, DataField,
                                        MapType, MultisetType, RowType, VectorType)
from pypaimon.schema.default_value import convert_default_value, validate_default_value
from pypaimon.schema.schema import Schema
from pypaimon.schema.schema_change import (RemoveOption, SchemaChange, SetOption,
                                           UpdateColumnDefaultValue)
from pypaimon.schema.schema_manager import SchemaManager
from pypaimon.schema.table_schema import TableSchema
from pypaimon.snapshot.snapshot_manager import SnapshotManager


class TestSchemaManagerBranch(unittest.TestCase):
    """Test cases for SchemaManager branch support."""

    def setUp(self):
        """Set up test fixtures."""
        self.temp_dir = tempfile.mkdtemp()
        self.file_io = FileIO.get(self.temp_dir, Options({}))
        self.table_path = f"{self.temp_dir}/test_db.db/test_table"

    def tearDown(self):
        """Clean up test fixtures."""
        import shutil
        if hasattr(self, 'temp_dir') and os.path.exists(self.temp_dir):
            shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_default_branch(self):
        """Test that SchemaManager uses default branch by default."""
        schema_manager = SchemaManager(self.file_io, self.table_path)
        self.assertEqual(schema_manager.branch, DEFAULT_MAIN_BRANCH)
        # branch path should be table path for main branch
        self.assertEqual(schema_manager.branch_path, self.table_path)

    def test_custom_branch(self):
        """Test that SchemaManager can be created with a custom branch."""
        branch_name = "feature-branch"
        schema_manager = SchemaManager(self.file_io, self.table_path, branch_name)
        self.assertEqual(schema_manager.branch, branch_name)
        # branch path should include branch name
        expected_branch_path = BranchManager.branch_path(
            self.table_path, branch_name
        )
        self.assertEqual(schema_manager.branch_path, expected_branch_path)

    def test_copy_with_branch(self):
        """Test that SchemaManager.copy_with_branch creates a new manager for a different branch."""
        # Create manager with main branch
        main_manager = SchemaManager(self.file_io, self.table_path)
        self.assertEqual(main_manager.branch, DEFAULT_MAIN_BRANCH)

        # Create manager for feature branch
        feature_branch = "feature-branch"
        feature_manager = main_manager.copy_with_branch(feature_branch)
        self.assertEqual(feature_manager.branch, feature_branch)
        # Original manager should still be on main branch
        self.assertEqual(main_manager.branch, DEFAULT_MAIN_BRANCH)

    def test_branch_path_for_main(self):
        """Test branch_path property for main branch."""
        schema_manager = SchemaManager(self.file_io, self.table_path)
        self.assertEqual(schema_manager.branch_path, self.table_path)

    def test_branch_path_for_custom_branch(self):
        """Test branch_path property for custom branch."""
        branch_name = "test-branch"
        schema_manager = SchemaManager(self.file_io, self.table_path, branch_name)
        expected_path = f"{self.table_path}/branch/branch-{branch_name}"
        self.assertEqual(schema_manager.branch_path, expected_path)


class TestBlobPartitionValidation(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.file_io = FileIO.get(self.temp_dir, Options({}))

    def tearDown(self):
        import shutil
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    @staticmethod
    def _schema(blob_type):
        return Schema(
            fields=[
                DataField(0, "id", AtomicType("INT")),
                DataField(1, "payload", blob_type),
            ],
            partition_keys=["payload"],
            options={
                "row-tracking.enabled": "true",
                "data-evolution.enabled": "true",
            },
        )

    def test_create_table_rejects_blob_partition_key(self):
        blob_types = [
            AtomicType("BLOB"),
            ArrayType(True, AtomicType("BLOB")),
            MapType(
                True,
                AtomicType("STRING", False),
                AtomicType("BLOB"),
            ),
        ]
        for index, blob_type in enumerate(blob_types):
            with self.subTest(blob_type=blob_type):
                manager = SchemaManager(
                    self.file_io,
                    f"{self.temp_dir}/test_db.db/create_{index}",
                )
                with self.assertRaisesRegex(
                    ValueError,
                    "can not be part of partition keys",
                ):
                    manager.create_table(self._schema(blob_type))

    def test_commit_rejects_array_blob_partition_key(self):
        manager = SchemaManager(
            self.file_io,
            f"{self.temp_dir}/test_db.db/commit",
        )
        table_schema = TableSchema.from_schema(
            0,
            self._schema(ArrayType(True, AtomicType("BLOB"))),
        )
        with self.assertRaisesRegex(
            ValueError,
            "can not be part of partition keys",
        ):
            manager.commit(table_schema)

    def test_create_table_allows_unsupported_map_blob_key(self):
        manager = SchemaManager(
            self.file_io,
            f"{self.temp_dir}/test_db.db/unsupported_map_key",
        )
        schema = Schema(
            fields=[
                DataField(0, "id", AtomicType("INT")),
                DataField(
                    1,
                    "payload",
                    MapType(
                        True,
                        AtomicType("BOOLEAN", False),
                        AtomicType("BLOB"),
                    ),
                ),
            ],
            options={
                "row-tracking.enabled": "true",
                "data-evolution.enabled": "true",
            },
        )

        table_schema = manager.create_table(schema)
        self.assertEqual(table_schema.fields[1].type, schema.fields[1].type)

    def test_create_table_rejects_unsupported_nested_blob(self):
        nested_types = [
            MapType(True, AtomicType("BLOB", False), AtomicType("INT")),
            RowType(
                True,
                [DataField(2, "nested_blob", AtomicType("BLOB"))],
            ),
            ArrayType(True, ArrayType(True, AtomicType("BLOB"))),
            MapType(
                True,
                AtomicType("STRING", False),
                ArrayType(True, AtomicType("BLOB")),
            ),
        ]

        for index, nested_type in enumerate(nested_types):
            with self.subTest(nested_type=nested_type):
                manager = SchemaManager(
                    self.file_io,
                    f"{self.temp_dir}/test_db.db/nested_blob_{index}",
                )
                schema = Schema(
                    fields=[
                        DataField(0, "id", AtomicType("INT")),
                        DataField(1, "payload", nested_type),
                    ],
                )
                with self.assertRaisesRegex(
                    ValueError,
                    "unsupported nested BLOB type",
                ):
                    manager.create_table(schema)

    def test_create_primary_key_blob_tables(self):
        blob_types = [
            ("scalar", AtomicType("BLOB"), {}),
            ("array", ArrayType(True, AtomicType("BLOB")), {}),
            (
                "map",
                MapType(
                    True,
                    AtomicType("STRING", False),
                    AtomicType("BLOB"),
                ),
                {},
            ),
            (
                "descriptor",
                AtomicType("BLOB"),
                {"blob-descriptor-field": "payload", "changelog-producer": "input"},
            ),
            (
                "view",
                AtomicType("BLOB"),
                {"blob-view-field": "payload", "changelog-producer": "input"},
            ),
            (
                "partial_update_ignore_retract",
                AtomicType("BLOB"),
                {
                    "merge-engine": "partial-update",
                    "fields.ts.sequence-group": "payload",
                    "fields.payload.aggregate-function": "last_non_null_value",
                    "fields.payload.ignore-retract": "true",
                },
            ),
            (
                "partial_update_ignore_delete",
                AtomicType("BLOB"),
                {
                    "merge-engine": "partial-update",
                    "fields.ts.sequence-group": "payload",
                    "fields.payload.aggregate-function": "last_non_null_value",
                    "partial-update.ignore-delete": "true",
                },
            ),
            (
                "partial_update_last_value",
                AtomicType("BLOB"),
                {
                    "merge-engine": "partial-update",
                    "fields.ts.sequence-group": "payload",
                    "fields.payload.aggregate-function": "last_value",
                },
            ),
            (
                "partial_update_inline_blob_agg",
                AtomicType("BLOB"),
                {
                    "merge-engine": "partial-update",
                    "blob-descriptor-field": "payload",
                    "fields.ts.sequence-group": "payload",
                    "fields.payload.aggregate-function": "last_non_null_value",
                },
            ),
        ]
        for suffix, blob_type, extra_options in blob_types:
            with self.subTest(kind=suffix):
                manager = SchemaManager(
                    self.file_io,
                    f"{self.temp_dir}/test_db.db/pk_blob_{suffix}",
                )
                schema = Schema(
                    fields=[
                        DataField(0, "id", AtomicType("INT", False)),
                        DataField(1, "ts", AtomicType("INT", False)),
                        DataField(2, "payload", blob_type),
                    ],
                    primary_keys=["id"],
                    options=extra_options,
                )
                table_schema = manager.create_table(schema)
                self.assertEqual(table_schema.primary_keys, ["id"])
                self.assertEqual(table_schema.fields[2].type, blob_type)

    def test_create_primary_key_blob_table_validation(self):
        cases = [
            (
                "row_tracking_with_pk",
                [
                    DataField(0, "id", AtomicType("INT", False)),
                    DataField(1, "payload", AtomicType("BLOB")),
                ],
                ["id"],
                {
                    "row-tracking.enabled": "true",
                    "data-evolution.enabled": "true",
                },
                "Cannot define primary-key for row tracking table.",
            ),
            (
                "video_frame_on_pk",
                [
                    DataField(0, "id", AtomicType("INT", False)),
                    DataField(1, "payload", AtomicType("BLOB")),
                ],
                ["id"],
                {"video-frame-field": "payload"},
                "'video-frame-field' only supports append-only tables.",
            ),
            (
                "managed_blob_in_pk",
                [
                    DataField(0, "id", AtomicType("INT", False)),
                    DataField(1, "payload", AtomicType("BLOB", False)),
                ],
                ["id", "payload"],
                {},
                r"Managed BLOB fields cannot be primary keys: \['payload'\]\.",
            ),
            (
                "managed_blob_in_bucket_key",
                [
                    DataField(0, "id", AtomicType("INT", False)),
                    DataField(1, "payload", AtomicType("BLOB")),
                ],
                ["id"],
                {"bucket-key": "payload"},
                r"Managed BLOB fields cannot be bucket keys: \['payload'\]\.",
            ),
            (
                "managed_blob_in_sequence_field",
                [
                    DataField(0, "id", AtomicType("INT", False)),
                    DataField(1, "payload", AtomicType("BLOB")),
                ],
                ["id"],
                {"sequence.field": "payload"},
                r"Managed BLOB fields cannot be sequence fields: \['payload'\]\.",
            ),
            (
                "inline_blob_in_pk",
                [
                    DataField(0, "id", AtomicType("INT", False)),
                    DataField(1, "payload", AtomicType("BLOB", False)),
                ],
                ["id", "payload"],
                {"blob-descriptor-field": "payload"},
                "can not be part of primary keys",
            ),
            (
                "inline_blob_in_bucket_key",
                [
                    DataField(0, "id", AtomicType("INT", False)),
                    DataField(1, "payload", AtomicType("BLOB")),
                ],
                ["id"],
                {"blob-view-field": "payload", "bucket-key": "payload"},
                "can not be part of bucket keys",
            ),
            (
                "managed_blob_invalid_merge_engine",
                [
                    DataField(0, "id", AtomicType("INT", False)),
                    DataField(1, "payload", AtomicType("BLOB")),
                ],
                ["id"],
                {"merge-engine": "aggregation"},
                "Primary-key managed BLOB tables only support the deduplicate, "
                "partial-update or first-row merge engine.",
            ),
            (
                "managed_blob_invalid_changelog_producer",
                [
                    DataField(0, "id", AtomicType("INT", False)),
                    DataField(1, "payload", AtomicType("BLOB")),
                ],
                ["id"],
                {"changelog-producer": "input"},
                "Primary-key managed BLOB tables only support changelog-producer 'none'.",
            ),
            (
                "managed_blob_external_paths",
                [
                    DataField(0, "id", AtomicType("INT", False)),
                    DataField(1, "payload", AtomicType("BLOB")),
                ],
                ["id"],
                {"data-file.external-paths": "file:///tmp/ext"},
                "Primary-key managed BLOB tables do not support 'data-file.external-paths'.",
            ),
            (
                "managed_blob_pk_clustering_override",
                [
                    DataField(0, "id", AtomicType("INT", False)),
                    DataField(1, "payload", AtomicType("BLOB")),
                ],
                ["id"],
                {"pk-clustering-override": "true"},
                "Primary-key managed BLOB tables do not support 'pk-clustering-override'.",
            ),
            (
                "managed_blob_partial_update_retract_agg",
                [
                    DataField(0, "id", AtomicType("INT", False)),
                    DataField(1, "ts", AtomicType("INT", False)),
                    DataField(2, "payload", AtomicType("BLOB")),
                ],
                ["id"],
                {
                    "merge-engine": "partial-update",
                    "fields.ts.sequence-group": "payload",
                    "fields.payload.aggregate-function": "last_non_null_value",
                },
                r"Managed BLOB field 'payload' cannot use aggregate function 'last_non_null_value' "
                r"because managed BLOB payloads are not retained in retract messages\. "
                r"Set 'fields\.payload\.ignore-retract' to true to ignore retract messages\.",
            ),
            (
                "managed_blob_partial_update_default_agg",
                [
                    DataField(0, "id", AtomicType("INT", False)),
                    DataField(1, "ts", AtomicType("INT", False)),
                    DataField(2, "payload", AtomicType("BLOB")),
                ],
                ["id"],
                {
                    "merge-engine": "partial-update",
                    "fields.ts.sequence-group": "payload",
                    "fields.default-aggregate-function": "last_non_null_value",
                },
                r"Managed BLOB field 'payload' cannot use aggregate function 'last_non_null_value' "
                r"because managed BLOB payloads are not retained in retract messages\. "
                r"Set 'fields\.payload\.ignore-retract' to true to ignore retract messages\.",
            ),
            (
                "managed_blob_as_sequence_group_ordering_field",
                [
                    DataField(0, "id", AtomicType("INT", False)),
                    DataField(1, "ts", AtomicType("INT", False)),
                    DataField(2, "payload", AtomicType("BLOB")),
                ],
                ["id"],
                {
                    "merge-engine": "partial-update",
                    "fields.payload.sequence-group": "ts",
                },
                r"Field 'payload' with type BLOB cannot be used as a sequence-group ordering "
                r"field in option 'fields\.payload\.sequence-group'\.",
            ),
            (
                "inline_blob_as_sequence_group_ordering_field",
                [
                    DataField(0, "id", AtomicType("INT", False)),
                    DataField(1, "ts", AtomicType("INT", False)),
                    DataField(2, "payload", AtomicType("BLOB")),
                ],
                ["id"],
                {
                    "merge-engine": "partial-update",
                    "blob-descriptor-field": "payload",
                    "fields.payload.sequence-group": "ts",
                },
                r"Field 'payload' with type BLOB cannot be used as a sequence-group ordering "
                r"field in option 'fields\.payload\.sequence-group'\.",
            ),
            (
                "pk_as_sequence_group_ordering_field",
                [
                    DataField(0, "id", AtomicType("INT", False)),
                    DataField(1, "ts", AtomicType("INT", False)),
                    DataField(2, "payload", AtomicType("BLOB")),
                ],
                ["id"],
                {
                    "merge-engine": "partial-update",
                    "fields.id.sequence-group": "payload",
                },
                r"The sequence-group 'fields\.id\.sequence-group' contains primary key field "
                r"'id', which is not allowed\. Primary key columns cannot be put in "
                r"sequence-group\.",
            ),
            (
                "pk_as_sequence_group_protected_field",
                [
                    DataField(0, "id", AtomicType("INT", False)),
                    DataField(1, "ts", AtomicType("INT", False)),
                    DataField(2, "payload", AtomicType("BLOB")),
                ],
                ["id"],
                {
                    "merge-engine": "partial-update",
                    "fields.ts.sequence-group": "id,payload",
                },
                r"The sequence-group 'fields\.ts\.sequence-group' contains primary key field "
                r"'id', which is not allowed\. Primary key columns cannot be put in "
                r"sequence-group\.",
            ),
        ]

        for name, fields, pks, opts, error_regex in cases:
            with self.subTest(case=name):
                manager = SchemaManager(
                    self.file_io,
                    f"{self.temp_dir}/test_db.db/pk_blob_invalid_{name}",
                )
                schema = Schema(
                    fields=fields,
                    primary_keys=pks,
                    options=opts,
                )
                with self.assertRaisesRegex(ValueError, error_regex):
                    manager.create_table(schema)


class TestOptionValidation(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.file_io = FileIO.get(self.temp_dir, Options({}))
        self.table_path = f"{self.temp_dir}/test_db.db/test_table"

    def tearDown(self):
        import shutil
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    @staticmethod
    def _schema(options=None):
        return Schema(
            fields=[DataField(0, "id", AtomicType("INT"))],
            options=options or {},
        )

    def test_create_rejects_invalid_target_file_row_num(self):
        key = CoreOptions.TARGET_FILE_ROW_NUM.key()
        max_value = CoreOptions.TARGET_FILE_ROW_NUM.default_value()
        manager = SchemaManager(self.file_io, self.table_path)

        invalid_values = [
            ("0", "should be at least 1"),
            (str(max_value + 1), f"should be at most {max_value}"),
        ]
        for value, message in invalid_values:
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, f"{key} {message}"):
                    manager.create_table(self._schema({key: value}))

    def test_alter_rejects_invalid_target_file_row_num(self):
        key = CoreOptions.TARGET_FILE_ROW_NUM.key()
        max_value = CoreOptions.TARGET_FILE_ROW_NUM.default_value()
        manager = SchemaManager(self.file_io, self.table_path)
        manager.create_table(self._schema())

        invalid_values = [
            ("-1", "should be at least 1"),
            (str(max_value + 1), f"should be at most {max_value}"),
        ]
        for value, message in invalid_values:
            with self.subTest(value=value):
                with self.assertRaisesRegex(RuntimeError, f"{key} {message}"):
                    manager.commit_changes([SetOption(key, value)])

        self.assertEqual(manager.latest().id, 0)
        self.assertNotIn(key, manager.latest().options)

    @staticmethod
    def _group_schema(options, primary_keys=("id",)):
        fields = [DataField(i, name, AtomicType("INT"))
                  for i, name in enumerate(("id", "ts", "offset", "channel"))]
        return Schema(fields=fields, primary_keys=list(primary_keys),
                      options={"bucket": "1" if primary_keys else "-1",
                               "merge-engine": "partial-update", **options})

    def test_create_rejects_empty_sequence_field(self):
        key = CoreOptions.SEQUENCE_FIELD.key()
        manager = SchemaManager(self.file_io, self.table_path)
        with self.assertRaisesRegex(ValueError, r"'sequence\.field' must not be empty"):
            manager.create_table(self._group_schema({key: ""}))
        self.assertIsNone(manager.latest())

    def test_alter_rejects_empty_sequence_field(self):
        key = CoreOptions.SEQUENCE_FIELD.key()
        manager = SchemaManager(self.file_io, self.table_path)
        original = manager.create_table(self._group_schema({key: "ts"}))

        with self.assertRaisesRegex(RuntimeError, r"'sequence\.field' must not be empty"):
            manager.commit_changes([SetOption(key, "")])

        persisted = SchemaManager(self.file_io, self.table_path).latest()
        self.assertEqual(persisted.id, original.id)
        self.assertEqual(persisted.options[key], "ts")

    def test_alter_legacy_empty_sequence_field(self):
        key = CoreOptions.SEQUENCE_FIELD.key()
        manager = SchemaManager(self.file_io, self.table_path)
        legacy = TableSchema.from_schema(0, self._group_schema({key: ""}))
        self.assertTrue(self.file_io.try_to_write_atomic(manager._to_schema_path(0), JSON.to_json(legacy)))
        self.assertEqual(manager.latest().options[key], "")

        manager.commit_changes([SetOption("write-only", "true")])

        persisted = SchemaManager(self.file_io, self.table_path).latest()
        self.assertEqual(persisted.id, 1)
        self.assertEqual(persisted.options["write-only"], "true")
        self.assertEqual(persisted.options[key], "")

        with self.assertRaisesRegex(RuntimeError, r"'sequence\.field' must not be empty"):
            manager.commit_changes([SetOption(key, "")])
        self.assertEqual(SchemaManager(self.file_io, self.table_path).latest().id, 1)

        manager.commit_changes([RemoveOption(key)])

        persisted = SchemaManager(self.file_io, self.table_path).latest()
        self.assertEqual(persisted.id, 2)
        self.assertNotIn(key, persisted.options)

    def test_create_rejects_invalid_sequence_group_sort_order(self):
        group = "fields.ts.sequence-group"
        order = group + ".sort-order"
        cases = [
            ({group: "channel", order: "invalid"}, ["id"], "Invalid value 'invalid'"),
            ({order: "ascending"}, ["id"], "corresponding sequence group"),
            ({"fields..sequence-group": "channel", "fields..sequence-group.sort-order": "ascending"},
             ["id"], "Missing ordering field"),
            ({group: "channel", order: "ascending"}, [], "primary-key"),
            ({group: "channel", order: "ascending", "merge-engine": "deduplicate"}, ["id"], "partial-update"),
        ]
        for i, (options, primary_keys, message) in enumerate(cases):
            with self.subTest(options=options, primary_keys=primary_keys):
                manager = SchemaManager(self.file_io, f"{self.table_path}_{i}")
                with self.assertRaisesRegex(ValueError, message):
                    manager.create_table(self._group_schema(options, primary_keys))
                self.assertIsNone(manager.latest())

    def test_create_rejects_conflicting_partial_update_delete_options(self):
        conflict = "{} and {} have conflicting behavior so should not be enabled at the same time."
        cases = [
            ({"ignore-delete": "true", "partial-update.remove-record-on-delete": "true"},
             conflict.format("ignore-delete", "partial-update.remove-record-on-delete")),
            ({"partial-update.ignore-delete": "true", "partial-update.remove-record-on-delete": "true"},
             conflict.format("ignore-delete", "partial-update.remove-record-on-delete")),
            ({"ignore-delete": "true", "fields.ts.sequence-group": "channel",
              "partial-update.remove-record-on-sequence-group": "ts"},
             conflict.format("ignore-delete", "partial-update.remove-record-on-sequence-group")),
            ({"fields.ts.sequence-group": "channel", "partial-update.remove-record-on-delete": "true"},
             conflict.format("sequence-group", "partial-update.remove-record-on-delete")),
            ({"fields.ts.sequence-group": "channel", "partial-update.remove-record-on-sequence-group": "offset"},
             "field 'offset' defined in 'partial-update.remove-record-on-sequence-group' option "
             "must be part of sequence groups"),
        ]
        for i, (options, message) in enumerate(cases):
            with self.subTest(options=options):
                manager = SchemaManager(self.file_io, f"{self.table_path}_{i}")
                with self.assertRaises(ValueError) as ctx:
                    manager.create_table(self._group_schema(options))
                self.assertEqual(message, str(ctx.exception))
                self.assertIsNone(manager.latest())
        # only primary-key partial-update tables are checked, like Java
        for i, (options, primary_keys) in enumerate([
            ({"merge-engine": "deduplicate", "ignore-delete": "true",
              "partial-update.remove-record-on-delete": "true"}, ["id"]),
            ({"ignore-delete": "true", "partial-update.remove-record-on-delete": "true"}, []),
        ]):
            manager = SchemaManager(self.file_io, f"{self.table_path}_ok_{i}")
            manager.create_table(self._group_schema(options, primary_keys))

    def test_alter_rejects_enabling_remove_record_on_delete_with_conflicts(self):
        for i, options in enumerate([{"ignore-delete": "true"}, {"fields.ts.sequence-group": "channel"}]):
            with self.subTest(options=options):
                manager = SchemaManager(self.file_io, f"{self.table_path}_{i}")
                manager.create_table(self._group_schema(options))
                with self.assertRaisesRegex(RuntimeError, "have conflicting behavior"):
                    manager.commit_changes([SetOption("partial-update.remove-record-on-delete", "true")])
                self.assertEqual(manager.latest().id, 0)
        manager = SchemaManager(self.file_io, f"{self.table_path}_enable")
        manager.create_table(self._group_schema({}))
        manager.commit_changes([SetOption("partial-update.remove-record-on-delete", "true")])
        self.assertEqual(manager.latest().options["partial-update.remove-record-on-delete"], "true")

    def test_alter_validates_final_sequence_group_sort_order(self):
        group = "fields.ts,offset.sequence-group"
        order = group + ".sort-order"
        manager = SchemaManager(self.file_io, self.table_path)
        manager.create_table(self._group_schema({}))
        manager.commit_changes([SetOption(order, "DeScEnDiNg"), SetOption(group, "channel")])
        for change, message in [(SetOption(order, "invalid"), "Invalid value 'invalid'"),
                                (RemoveOption(group), "corresponding sequence group")]:
            with self.subTest(change=change):
                with self.assertRaisesRegex(RuntimeError, message):
                    manager.commit_changes([change])
                self.assertEqual(manager.latest().id, 1)
                self.assertEqual(manager.latest().options[order], "DeScEnDiNg")
                self.assertEqual(manager.latest().options[group], "channel")
        manager.commit_changes([RemoveOption(group), RemoveOption(order)])
        self.assertNotIn(order, manager.latest().options)

    def test_rename_sequence_group_columns(self):
        group = "fields.ts, offset.sequence-group"
        for direction in (None, "ascending"):
            with self.subTest(direction=direction):
                options = {group: "channel, ascending"}
                if direction:
                    options[group + ".sort-order"] = direction
                schema = self._group_schema(options)
                schema.fields.append(DataField(4, "ascending", AtomicType("INT")))
                manager = SchemaManager(self.file_io, f"{self.table_path}_{direction}")
                manager.create_table(schema)

                manager.commit_changes([SchemaChange.rename_column("offset", "position"),
                                        SchemaChange.rename_column("ascending", "source")])

                expected = {"fields.ts,position.sequence-group": "channel,source"}
                if direction:
                    expected["fields.ts,position.sequence-group.sort-order"] = direction
                stored = SchemaManager(self.file_io, manager.table_path).latest()
                self.assertEqual({k: v for k, v in stored.options.items() if k.startswith("fields.")},
                                 expected)

    def test_remove_original_group_after_dropping_renamed_ordering_column(self):
        group = "fields.ts, offset.sequence-group"
        renamed = "fields.ts,position.sequence-group"
        for rebind in (False, True):
            with self.subTest(rebind=rebind):
                manager = SchemaManager(self.file_io, f"{self.table_path}_{rebind}")
                manager.create_table(self._group_schema({group: "channel", group + ".sort-order": "descending"}))
                changes = [SchemaChange.rename_column("offset", "position"), SchemaChange.drop_column("position")]
                if rebind:
                    changes.extend([SchemaChange.add_column("position", AtomicType("INT")),
                                    RemoveOption(renamed), SetOption(renamed, "channel"),
                                    SetOption(renamed + ".sort-order", "ascending")])
                changes.extend([RemoveOption(group), RemoveOption(group + ".sort-order")])

                stored = manager.commit_changes(changes)
                expected = {renamed: "channel", renamed + ".sort-order": "ascending"} if rebind else {}
                self.assertEqual({k: v for k, v in stored.options.items() if k.startswith("fields.")}, expected)

    def test_remove_original_group_and_sort_order_after_name_reuse(self):
        group = "fields.ts,offset.sequence-group"
        renamed = "fields.ts,position.sequence-group"
        order = renamed + ".sort-order"
        # A SET under the new key is explicit even when it repeats the inherited value.
        for index, explicit in enumerate([
            {},
            {renamed: "channel"},
            {renamed: "channel", order: "descending"},
            {renamed: "offset", order: "ascending"},
        ]):
            with self.subTest(explicit=explicit):
                manager = SchemaManager(self.file_io, f"{self.table_path}_{index}")
                manager.create_table(self._group_schema({group: "channel", group + ".sort-order": "descending"}))
                changes = [SchemaChange.rename_column("offset", "position"),
                           SchemaChange.add_column("offset", AtomicType("INT"))]
                changes.extend(SetOption(key, value) for key, value in explicit.items())
                changes.extend([RemoveOption(group), RemoveOption(group + ".sort-order")])

                stored = manager.commit_changes(changes)
                self.assertEqual({k: v for k, v in stored.options.items() if k.startswith("fields.")}, explicit)

    def test_rename_requires_explicit_binding_for_readded_protected_column(self):
        manager = SchemaManager(self.file_io, self.table_path)
        aggregation = "fields.channel.aggregate-function"
        original = manager.create_table(self._group_schema({"fields.ts.sequence-group": "channel", aggregation: "sum"}))
        changes = [SchemaChange.drop_column("channel"), SchemaChange.add_column("channel", AtomicType("INT")),
                   SchemaChange.rename_column("ts", "stamp")]

        with self.assertRaisesRegex(ValueError, r"fields\.stamp\.sequence-group.*dropped field"):
            manager.commit_changes(changes)
        self.assertEqual(manager.latest(), original)

        group = "fields.stamp.sequence-group"
        stored = manager.commit_changes(changes + [SetOption(group, "channel")])
        self.assertEqual(stored.options[group], "channel")
        self.assertNotIn(aggregation, stored.options)
        self.assertGreater(next(f.id for f in stored.fields if f.name == "channel"), original.highest_field_id)

    def test_rename_keeps_aggregation_explicitly_set_after_drop(self):
        manager = SchemaManager(self.file_io, self.table_path)
        key = "fields.channel.aggregate-function"
        group = "fields.ts.sequence-group"
        manager.create_table(self._group_schema({group: "channel", key: "sum"}))
        manager.commit_changes([SchemaChange.drop_column("channel"), SetOption(key, "sum"),
                                SchemaChange.rename_column("offset", "channel"), SetOption(group, "channel")])
        self.assertEqual(manager.latest().options[key], "sum")

    def test_rename_new_column_checks_default_aggregation(self):
        manager = SchemaManager(self.file_io, self.table_path)
        original = manager.create_table(self._group_schema({
            "fields.ts.sequence-group": "offset,channel",
            "fields.default-aggregate-function": "sum",
        }))
        changes = [SchemaChange.add_column("extra", AtomicType("INT")),
                   SchemaChange.rename_column("extra", "total")]
        with self.assertRaisesRegex(ValueError, "total.*requires a sequence group"):
            manager.commit_changes(changes)
        self.assertEqual(manager.latest(), original)

        key = "fields.total.aggregate-function"
        stored = manager.commit_changes(changes + [SetOption(key, "last_non_null_value")])
        self.assertEqual(stored.options[key], "last_non_null_value")

    def test_rename_preserves_sequence_group_on_conflict(self):
        manager = SchemaManager(self.file_io, self.table_path)
        schema = self._group_schema({
            "fields.ts.sequence-group": "channel",
            "fields.offset.sequence-group": "label",
            "fields.channel.aggregate-function": "sum",
            "fields.channel.ignore-retract": "true",
        })
        schema.fields.append(DataField(4, "label", AtomicType("INT")))
        original = manager.create_table(schema)
        for changes, message in [
            ([SchemaChange.rename_column("channel", "first,second")], "sequence-group field list"),
            ([SchemaChange.drop_column("offset"),
              SchemaChange.rename_column("ts", "offset")], "target already configured"),
            ([SetOption("fields.total.aggregate-function", "max"),
              SchemaChange.rename_column("channel", "total")], "target already configured"),
            ([SetOption("fields.total.ignore-retract", "false"),
              SchemaChange.rename_column("channel", "total")], "target already configured"),
        ]:
            with self.subTest(message=message):
                with self.assertRaisesRegex(ValueError, message):
                    manager.commit_changes(changes)
                stored = SchemaManager(self.file_io, self.table_path).latest()
                self.assertEqual(stored.id, original.id)
                self.assertEqual(stored.options, original.options)


class TestAlterTableOptions(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        self.file_io = FileIO.get(self.temp_dir.name, Options({}))
        self.manager = SchemaManager(self.file_io, self.temp_dir.name)

    def _alter(self, options, changes, has_snapshots=True):
        schema = TableSchema.from_schema(0, Schema(
            fields=[DataField(0, "id", AtomicType("INT"))], options=options))
        with patch.object(SnapshotManager, "get_latest_snapshot",
                          return_value=object() if has_snapshots else None):
            return self.manager._generate_table_schema(schema, changes).options

    def _assert_rejected(self, options, changes, message):
        with self.assertRaises(NotImplementedError) as ctx:
            self._alter(options, changes)
        self.assertEqual(str(ctx.exception), message)

    def test_immutable_options(self):
        for key in CoreOptions.IMMUTABLE_OPTIONS | {"bucket-function.provider"}:
            with self.subTest(key=key):
                old_value = "false" if key == "primary-key.nullable" else "old"
                for options, change in [
                    ({}, SetOption(key, "new")),
                    ({key: old_value}, SetOption(key, "new")),
                    ({}, RemoveOption(key)),
                    ({key: old_value}, RemoveOption(key)),
                ]:
                    self._assert_rejected(options, [change], f"Change '{key}' is not supported yet.")
                self.assertEqual(self._alter({key: old_value}, [SetOption(key, old_value)]), {key: old_value})

    def test_bucket_changes(self):
        for old_value, new_value, message in [
            (None, "4", "Cannot change bucket when it is -1."),
            (None, "-1", "Cannot change bucket when it is -1."),
            ("-1", "4", "Cannot change bucket when it is -1."),
            ("-1", "-01", "Cannot change bucket when it is -1."),
            ("4", "-1", "Cannot change bucket to -1."),
        ]:
            with self.subTest(old=old_value, new=new_value):
                options = {} if old_value is None else {"bucket": old_value}
                self._assert_rejected(options, [SetOption("bucket", new_value)], message)
        for options in [{}, {"bucket": "-1"}, {"bucket": "4"}]:
            self._assert_rejected(options, [RemoveOption("bucket")], "Cannot reset bucket.")
        for old_value, new_value in [
            ("-1", "-1"), ("4", "8"), ("4", "+4"), ("-2", "4"),
            ("4", "2147483647"), ("4", "-2147483648"), ("4", "\uff14"), ("4", "0" * 5000 + "4"),
        ]:
            self.assertEqual(
                self._alter({"bucket": old_value}, [SetOption("bucket", new_value)]),
                {"bucket": new_value})

    def test_bucket_requires_java_integer(self):
        for value in ["", "+", "invalid", " 4", "4 ", "4_0", "1.0", "2147483648", "-2147483649", "\U0001d7dc"]:
            for old_value, new_value in [("4", value), (value, "4")]:
                with self.subTest(old=old_value, new=new_value):
                    with self.assertRaises(ValueError) as ctx:
                        self._alter({"bucket": old_value}, [SetOption("bucket", new_value)])
                    self.assertEqual(str(ctx.exception), f'For input string: "{value}"')

    def test_deletion_vectors_changes(self):
        key = "deletion-vectors.enabled"
        for old_value, new_value in [(None, "true"), ("false", "true"), ("true", "false"), ("true", None)]:
            for modifiable in [None, "false", "no"]:
                options = {} if old_value is None else {key: old_value}
                if modifiable is not None:
                    options["deletion-vectors.modifiable"] = modifiable
                message = (
                    f"Cannot change deletion vectors mode from {old_value or 'false'} to {new_value or 'false'}. "
                    "If modifying table deletion-vectors mode without full-compaction, "
                    "this may result in data duplication. If you are confident, you can set table option "
                    "'deletion-vectors.modifiable' = 'true' to allow deletion vectors modification.")
                changes = [SetOption(key, new_value)]
                if new_value == "false":
                    changes.append(RemoveOption(key))
                for change in changes:
                    with self.subTest(old=old_value, new=new_value, modifiable=modifiable, change=change):
                        self._assert_rejected(options, [change], message)
        for old_value, new_value in [(None, "false"), ("false", "FALSE"), ("true", "TRUE")]:
            options = {} if old_value is None else {key: old_value}
            self.assertEqual(self._alter(options, [SetOption(key, new_value)])[key], new_value)
        for options in [{}, {key: "false"}]:
            self.assertEqual(self._alter(options, [RemoveOption(key)]), {})
        for change in [SetOption(key, "true"), SetOption(key, "false"), RemoveOption(key)]:
            for old_value in ["false", "true"]:
                options = {key: old_value, "deletion-vectors.modifiable": "TRUE"}
                result = self._alter(options, [change])
                self.assertEqual(result.get(key), getattr(change, "value", None))

    def test_options_cannot_be_disabled(self):
        for key, message in [
            ("ignore-delete", "Cannot change ignore-delete from true to false."),
            ("ignore-update-before", "Cannot change ignore-update-before from true to false."),
            ("partial-update.remove-record-on-delete",
             "Cannot change partial-update.remove-record-on-delete from true to false."),
            ("data-evolution.nested-field.enabled",
             "Cannot disable table option 'data-evolution.nested-field.enabled'."),
        ]:
            with self.subTest(key=key):
                for change in [SetOption(key, "false"), SetOption(key, None), SetOption(key, "no"),
                               RemoveOption(key)]:
                    self._assert_rejected({key: "TRUE"}, [change], message)
                for old_value in [None, "false", "true"]:
                    options = {} if old_value is None else {key: old_value}
                    self.assertEqual(self._alter(options, [SetOption(key, "true")]), {key: "true"})
                for options in [{}, {key: "false"}]:
                    self.assertEqual(self._alter(options, [RemoveOption(key)]), {})

    def test_clustering_columns(self):
        key = "clustering.columns"
        for override in ["true", "false"]:
            for old_value in [None, "id"]:
                options = {"pk-clustering-override": override}
                if old_value is not None:
                    options[key] = old_value
                self._assert_rejected(options, [SetOption(key, "name")],
                                      "Cannot change clustering.columns when pk-clustering-override enabled.")
                self._assert_rejected(options, [RemoveOption(key)],
                                      "Cannot reset clustering.columns when pk-clustering-override enabled.")
            self.assertEqual(self._alter(options, [SetOption(key, "id")]), options)
        self.assertEqual(self._alter({}, [SetOption(key, "id")]), {key: "id"})
        self.assertEqual(self._alter({key: "id"}, [RemoveOption(key)]), {})

    def test_guards_require_snapshots(self):
        for options, key, value in [
            ({"bucket": "-1"}, "bucket", "4"),
            ({"bucket": "4"}, "bucket", "-1"),
            ({"deletion-vectors.enabled": "true"}, "deletion-vectors.enabled", "false"),
            ({"ignore-delete": "true"}, "ignore-delete", "false"),
            ({"ignore-update-before": "true"}, "ignore-update-before", "false"),
            ({"data-evolution.nested-field.enabled": "true"}, "data-evolution.nested-field.enabled", "false"),
            ({"pk-clustering-override": "true", "clustering.columns": "id"}, "clustering.columns", "name"),
            ({"bucket-function.provider": "old"}, "bucket-function.provider", "new"),
        ]:
            with self.subTest(key=key):
                self.assertEqual(self._alter(options, [SetOption(key, value)], False)[key], value)
                self.assertNotIn(key, self._alter(options, [RemoveOption(key)], False))
        for change in [SetOption("type", "format-table"), RemoveOption("type")]:
            with self.assertRaisesRegex(NotImplementedError, "Change 'type' is not supported yet."):
                self._alter({}, [change], False)

    def test_checks_accept_native_option_values(self):
        self.assertEqual(self._alter({"bucket": 2}, [SetOption("bucket", "4")]), {"bucket": "4"})
        self.assertEqual(self._alter({"bucket": -1}, [SetOption("bucket", "-1")]), {"bucket": -1})
        self.assertEqual(self._alter({"ignore-delete": True}, [SetOption("ignore-delete", "true")]),
                         {"ignore-delete": "true"})
        self.assertEqual(self._alter({"partition.default-name": True}, [SetOption("partition.default-name", "true")]),
                         {"partition.default-name": "true"})
        self.assertEqual(self._alter({"deletion-vectors.enabled": "yes"}, [SetOption("deletion-vectors.enabled", "1")]),
                         {"deletion-vectors.enabled": "1"})
        with self.assertRaisesRegex(NotImplementedError, "Cannot change deletion vectors mode"):
            self._alter({"deletion-vectors.enabled": "false"}, [SetOption("deletion-vectors.enabled", "yes")])
        dv = "deletion-vectors.enabled"
        self.assertEqual(self._alter({dv: 1.0}, [SetOption(dv, "true")]), {dv: "true"})
        self.assertEqual(self._alter({"ignore-update-before": "yes"}, [SetOption("ignore-update-before", "false")]),
                         {"ignore-update-before": "false"})
        self.assertEqual(self._alter({"merge-engine": "first-row"}, [SetOption("merge-engine", MergeEngine.FIRST_ROW)]),
                         {"merge-engine": "first-row"})
        with self.assertRaisesRegex(NotImplementedError, "Cannot change ignore-delete from true to false"):
            self._alter({"ignore-delete": True}, [SetOption("ignore-delete", "false")])
        options = {"deletion-vectors.modifiable": True}
        self.assertEqual(self._alter(options, [SetOption("deletion-vectors.enabled", "true")]),
                         {"deletion-vectors.modifiable": True, "deletion-vectors.enabled": "true"})

    def test_checks_use_original_options(self):
        key = "deletion-vectors.enabled"
        modifiable = "deletion-vectors.modifiable"
        for changes in [
            [SetOption(modifiable, "true"), SetOption(key, "true")],
            [SetOption(modifiable, "true"), RemoveOption(key)],
        ]:
            options = {key: "true"} if isinstance(changes[1], RemoveOption) else {}
            with self.assertRaisesRegex(NotImplementedError, "Cannot change deletion vectors mode"):
                self._alter(options, changes)
        self.assertEqual(self._alter({modifiable: "true"}, [RemoveOption(modifiable), SetOption(key, "true")]),
                         {key: "true"})
        self.assertEqual(self._alter({}, [SetOption("ignore-delete", "true"), SetOption("ignore-delete", "false")]),
                         {"ignore-delete": "false"})
        self.assertEqual(self._alter({"bucket": "4"}, [SetOption("bucket", "8"), SetOption("bucket", "4")]),
                         {"bucket": "4"})

    def test_normalized_unchanged_options(self):
        for options in [{}, {"type": "table"}, {"type": "TABLE"}]:
            self.assertEqual(self._alter(options, [SetOption("type", "TaBlE")]), options)
        schema = TableSchema.from_schema(0, Schema(
            fields=[DataField(0, "id", AtomicType("INT"))], primary_keys=["id"], partition_keys=["id"]))
        with patch.object(SnapshotManager, "get_latest_snapshot", return_value=object()):
            result = self.manager._generate_table_schema(schema, [
                SetOption("primary-key", " id, "), SetOption("partition", " id, ")])
        self.assertEqual(result.options, schema.options)


class TestRowTrackingValidation(unittest.TestCase):
    """Row tracking tables must follow Java SchemaValidation#validateRowTracking."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.file_io = FileIO.get(self.temp_dir, Options({}))
        self.table_path = f"{self.temp_dir}/test_db.db/test_table"

    def tearDown(self):
        import shutil
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    @staticmethod
    def _schema(options=None, primary_keys=None):
        return Schema(
            fields=[
                DataField(0, "id", AtomicType("INT", False)),
                DataField(1, "name", AtomicType("STRING")),
            ],
            primary_keys=primary_keys or [],
            options=options or {},
        )

    def test_create_rejects_row_tracking_with_fixed_or_postpone_bucket(self):
        manager = SchemaManager(self.file_io, self.table_path)
        for bucket in ["1", "16", "-2"]:
            with self.subTest(bucket=bucket):
                with self.assertRaisesRegex(
                    ValueError,
                    "Cannot define bucket for row tracking table, "
                    "it only support bucket = -1",
                ):
                    manager.create_table(self._schema({
                        "row-tracking.enabled": "true",
                        "bucket": bucket,
                    }))
        self.assertIsNone(manager.latest())

    def test_create_rejects_row_tracking_with_primary_key(self):
        manager = SchemaManager(self.file_io, self.table_path)
        with self.assertRaisesRegex(
            ValueError, "Cannot define primary-key for row tracking table"
        ):
            manager.create_table(self._schema(
                {"row-tracking.enabled": "true"}, primary_keys=["id"]))
        self.assertIsNone(manager.latest())

    def test_create_allows_row_tracking_with_unaware_bucket(self):
        for options in [
            {"row-tracking.enabled": "true"},
            {"row-tracking.enabled": "true", "bucket": "-1"},
            {"row-tracking.enabled": "true", "data-evolution.enabled": "true"},
        ]:
            with self.subTest(options=options):
                temp_dir = tempfile.mkdtemp(dir=self.temp_dir)
                manager = SchemaManager(self.file_io, f"{temp_dir}/t")
                manager.create_table(self._schema(options))
                self.assertEqual(manager.latest().id, 0)

    def test_create_rejects_data_evolution_without_row_tracking(self):
        manager = SchemaManager(self.file_io, self.table_path)
        for options in [
            {"data-evolution.enabled": "true"},
            {"data-evolution.enabled": "true", "row-tracking.enabled": "false"},
        ]:
            with self.subTest(options=options):
                with self.assertRaisesRegex(
                    ValueError,
                    "Data evolution config must enabled with row-tracking.enabled",
                ):
                    manager.create_table(self._schema(options))
        self.assertIsNone(manager.latest())

    def test_create_allows_fixed_bucket_without_row_tracking(self):
        manager = SchemaManager(self.file_io, self.table_path)
        manager.create_table(self._schema({"bucket": "4"}, primary_keys=["id"]))
        self.assertEqual(manager.latest().id, 0)

    def test_alter_rejects_enabling_row_tracking_on_fixed_bucket_table(self):
        manager = SchemaManager(self.file_io, self.table_path)
        manager.create_table(self._schema({"bucket": "4"}, primary_keys=["id"]))

        with self.assertRaisesRegex(
            RuntimeError, "Cannot define primary-key for row tracking table"
        ):
            manager.commit_changes([SetOption("row-tracking.enabled", "true")])

        self.assertEqual(manager.latest().id, 0)
        self.assertNotIn("row-tracking.enabled", manager.latest().options)


class TestColumnAndKeyValidation(unittest.TestCase):
    """create_table and alter_table reject the column and key lists Java's Schema rejects."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        warehouse = os.path.join(self.temp_dir, "warehouse")
        self.catalog = CatalogFactory.create({"warehouse": warehouse})
        self.catalog.create_database("default", True)

    def tearDown(self):
        import shutil
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    @staticmethod
    def _schema(names=("id", "dt"), partition_keys=None, primary_keys=None):
        return Schema(
            fields=[DataField(i, name, AtomicType("INT", False))
                    for i, name in enumerate(names)],
            partition_keys=partition_keys or [],
            primary_keys=primary_keys or [],
            options={"bucket": "1"} if primary_keys else {},
        )

    def test_create_table_rejects_key_that_is_not_a_column(self):
        for kwargs, message in (
                ({"partition_keys": ["dtt"]}, "should include all partition fields"),
                ({"primary_keys": ["idd"]}, "should include all primary key constraint")):
            with self.subTest(**kwargs):
                with self.assertRaisesRegex(ValueError, message):
                    self.catalog.create_table("default.t", self._schema(**kwargs), False)
                # Nothing is persisted, so the name can be used again.
                with self.assertRaises(TableNotExistException):
                    self.catalog.get_table("default.t")

    def test_alter_table_rejects_rename_that_drops_a_primary_key(self):
        self.catalog.create_table(
            "default.t", self._schema(primary_keys=["id"]), False)
        # Each rename maps the old key once, so the key becomes 'middle'.
        with self.assertRaisesRegex(
                RuntimeError, "should include all primary key constraint"):
            self.catalog.alter_table("default.t", [
                SchemaChange.rename_column("id", "middle"),
                SchemaChange.rename_column("middle", "new_id"),
            ], False)
        table = self.catalog.get_table("default.t")
        self.assertEqual(0, table.table_schema.id)
        self.assertEqual(["id"], table.table_schema.primary_keys)

        self.catalog.alter_table(
            "default.t", [SchemaChange.rename_column("id", "new_id")], False)
        self.assertEqual(
            ["new_id"], self.catalog.get_table("default.t").table_schema.primary_keys)

    def test_create_table_rejects_duplicates(self):
        cases = [
            ({"names": ("id", "id")}, "must not contain duplicate fields"),
            ({"partition_keys": ["dt", "dt"]}, "Partition key constraint"),
            ({"primary_keys": ["id", "id"]}, "Primary key constraint"),
        ]
        for kwargs, message in cases:
            with self.subTest(**kwargs):
                with self.assertRaisesRegex(ValueError, message):
                    self.catalog.create_table("default.t", self._schema(**kwargs), False)


class TestExternalSchemaValidation(unittest.TestCase):

    @staticmethod
    def _schema(offset=0):
        return Schema(
            fields=[
                DataField(offset + 9, 'id', AtomicType('INT', False), 'identifier', '0'),
                DataField(offset + 20, 'pt', AtomicType('STRING', False)),
                DataField(offset + 30, 'payload', MapType(
                    True, RowType(False, [DataField(offset + 31, 'key', AtomicType('INT', False))]),
                    ArrayType(True, MultisetType(False, RowType(True, [
                        DataField(offset + 32, 'text', AtomicType('STRING'), 'nested value'),
                    ]))))),
                DataField(offset + 40, 'embedding', VectorType(True, AtomicType('FLOAT'), 3)),
            ],
            partition_keys=['pt'], primary_keys=['id', 'pt'],
            options={'bucket': '1', 'file.format': 'parquet', 'owner': 'original'},
        )

    def test_accepts_different_field_ids_without_mutating_inputs(self):
        existing, provided = self._schema(), self._schema(100)
        before = deepcopy((existing, provided))

        SchemaManager.check_schema_for_external_table(existing, provided)

        self.assertEqual((existing, provided), before)

    def test_accepts_omitted_definitions_and_owner_path_overrides(self):
        existing = self._schema()
        provided = Schema(options={'path': 'file:///registered', 'owner': 'new-owner'})

        SchemaManager.check_schema_for_external_table(existing, provided)
        SchemaManager.check_schema_for_external_table(
            existing, Schema(options={'file.format': 'parquet'}))

    def test_accepts_equivalent_logical_type_spellings(self):
        cases = [
            ('TIMESTAMP(6) WITH LOCAL TIME ZONE', 'TIMESTAMP_LTZ(6)'),
            ('TIMESTAMP WITH LOCAL TIME ZONE', 'TIMESTAMP_LTZ(6)'),
            ('TIMESTAMP_LTZ', 'TIMESTAMP(6) WITH LOCAL TIME ZONE'),
            ('TIMESTAMP', 'TIMESTAMP(6)'),
            ('TIMESTAMP(3) WITHOUT TIME ZONE', 'TIMESTAMP(3)'),
            ('TIME', 'TIME(0)'),
            ('TIME(3) WITHOUT TIME ZONE', 'TIME(3)'),
            ('DECIMAL(12,2)', 'DECIMAL(12, 2)'),
            ('NUMERIC(12)', 'DECIMAL(12, 0)'),
            ('DEC', 'DECIMAL(10, 0)'),
            ('DECIMAL', 'DECIMAL(10)'),
            ('INTEGER', 'INT'),
            ('DOUBLE PRECISION', 'DOUBLE'),
            ('CHAR', 'CHAR(1)'),
            ('VARCHAR', 'VARCHAR(1)'),
            ('STRING', 'VARCHAR(2147483647)'),
            ('BINARY', 'BINARY(1)'),
            ('VARBINARY', 'VARBINARY(1)'),
            ('BYTES', 'VARBINARY(2147483647)'),
            (' decimal ( 12 , 02 ) ', 'DECIMAL(12, 2)'),
        ]
        for source, target in cases:
            with self.subTest(source=source, target=target):
                existing = Schema(fields=[DataField(7, 'value', AtomicType(source))])
                provided = Schema(fields=[DataField(0, 'value', AtomicType(target))])
                before = deepcopy((existing, provided))
                SchemaManager.check_schema_for_external_table(existing, provided)
                SchemaManager.check_schema_for_external_table(provided, existing)
                self.assertEqual((existing, provided), before)

    def test_rejects_different_logical_types(self):
        cases = [
            ('TIMESTAMP(6) WITH LOCAL TIME ZONE', 'TIMESTAMP_LTZ(3)'),
            ('TIMESTAMP(6) WITH LOCAL TIME ZONE', 'TIMESTAMP_LTZ(5)'),
            ('TIMESTAMP(6) WITH LOCAL TIME ZONE', 'TIMESTAMP(6)'),
            ('DECIMAL(12, 2)', 'NUMERIC(12, 3)'),
            ('DECIMAL(12, 0)', 'DECIMAL(13)'),
            ('TIME', 'TIME(6)'),
            ('VARCHAR', 'STRING'),
            ('VARCHAR(10)', 'VARCHAR(11)'),
            ('CHAR(10)', 'VARCHAR(10)'),
            ('BINARY(10)', 'VARBINARY(10)'),
            ('BYTES', 'BLOB'),
        ]
        for source, target in cases:
            with self.subTest(source=source, target=target):
                existing = Schema(fields=[DataField(7, 'value', AtomicType(source))])
                provided = Schema(fields=[DataField(0, 'value', AtomicType(target))])
                with self.assertRaisesRegex(ValueError, 'External table fields'):
                    SchemaManager.check_schema_for_external_table(existing, provided)

    def test_rejects_conflicting_fields(self):
        cases = [
            ('count', lambda s: s.fields.pop()),
            ('order', lambda s: s.fields.reverse()),
            ('name', lambda s: setattr(s.fields[0], 'name', 'other')),
            ('type', lambda s: setattr(s.fields[0], 'type', AtomicType('BIGINT', False))),
            ('nullable', lambda s: setattr(s.fields[0].type, 'nullable', True)),
            ('description', lambda s: setattr(s.fields[0], 'description', 'changed')),
            ('default', lambda s: setattr(s.fields[0], 'default_value', '1')),
            ('map-key', lambda s: setattr(s.fields[2].type.key.fields[0], 'name', 'other')),
            ('nested', lambda s: setattr(
                s.fields[2].type.value.element.element.fields[0].type, 'nullable', False)),
            ('vector-length', lambda s: setattr(s.fields[3].type, 'length', 4)),
            ('vector-element', lambda s: setattr(s.fields[3].type, 'element', AtomicType('DOUBLE'))),
        ]
        for name, change in cases:
            with self.subTest(change=name):
                existing, provided = self._schema(), self._schema(100)
                change(provided)
                with self.assertRaisesRegex(ValueError, 'External table fields'):
                    SchemaManager.check_schema_for_external_table(existing, provided)

    def test_rejects_conflicting_keys_and_options(self):
        cases = [
            (Schema(partition_keys=['id']), 'partition keys'),
            (Schema(primary_keys=['pt', 'id']), 'primary keys'),
            (Schema(options={'file.format': 'orc'}), "option 'file.format'"),
            (Schema(options={'new.option': 'value'}), "option 'new.option'"),
        ]
        for provided, message in cases:
            with self.subTest(message=message):
                with self.assertRaisesRegex(ValueError, message):
                    SchemaManager.check_schema_for_external_table(self._schema(), provided)


class TestUpdateColumnDefaultValue(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.file_io = FileIO.get(self.temp_dir, Options({}))
        self.table_path = f"{self.temp_dir}/test_db.db/defaults"
        self.manager = SchemaManager(self.file_io, self.table_path)
        self.manager.create_table(Schema(fields=[
            DataField(0, "id", AtomicType("INT")),
            DataField(1, "name", AtomicType("STRING")),
            DataField(2, "info", RowType(True, [
                DataField(3, "uid", AtomicType("INT")),
            ])),
            DataField(4, "values", ArrayType(True, AtomicType("INT"))),
        ]))

    def tearDown(self):
        import shutil
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def _field(self, name):
        for field in self.manager.latest().fields:
            if field.name == name:
                return field
        raise AssertionError(name)

    def test_sets_and_clears_default_value(self):
        updated = self.manager.commit_changes([
            UpdateColumnDefaultValue(["id"], "10"),
            UpdateColumnDefaultValue(["name"], "'hello'"),
        ])
        self.assertEqual("10", updated.fields[0].default_value)
        self.assertEqual("'hello'", updated.fields[1].default_value)

        cleared = self.manager.commit_changes([
            UpdateColumnDefaultValue(["id"], None),
        ])
        self.assertIsNone(cleared.fields[0].default_value)
        self.assertEqual("'hello'", self._field("name").default_value)

    def test_sets_nested_field_default(self):
        updated = self.manager.commit_changes([
            UpdateColumnDefaultValue(["info", "uid"], "7"),
        ])
        info = updated.fields[2]
        self.assertEqual("7", info.type.fields[0].default_value)
        self.assertIsNone(info.default_value)

    def test_rejects_value_that_does_not_match_type(self):
        with self.assertRaisesRegex(RuntimeError, "Unsupported default value `nope`"):
            self.manager.commit_changes([
                UpdateColumnDefaultValue(["id"], "nope"),
            ])
        self.assertIsNone(self._field("id").default_value)
        self.assertEqual(0, self.manager.latest().id)

    def test_rejects_missing_column(self):
        with self.assertRaises(ColumnNotExistException):
            self.manager.commit_changes([
                UpdateColumnDefaultValue(["missing"], "1"),
            ])

    def test_default_dates_outside_datetime_year_range(self):
        def legacy_weekday(year, month, day):
            # Python 3.6 computes calendar weekdays directly with datetime.date.
            return date(year, month, day).weekday()

        with patch('calendar.weekday', side_effect=legacy_weekday):
            validate_default_value(AtomicType('DATE'), '0000-02-29')
            timestamp_type = AtomicType('TIMESTAMP(3)')
            validate_default_value(timestamp_type, '+12345-01-01')
            self.assertEqual(
                convert_default_value(timestamp_type, '+12000-02-31'),
                convert_default_value(timestamp_type, '+12000-02-29'),
            )

    def test_accepts_scalar_defaults_java_accepts(self):
        cases = [
            ("BOOLEAN", "yes"),
            ("TINYINT", "127"),
            ("TINYINT", "-128"),
            ("SMALLINT", "32767"),
            ("INT", "10."),
            ("INT", ".5"),
            ("BIGINT", "9223372036854775807"),
            ("DECIMAL(10, 2)", "12345"),
            ("DECIMAL(10, 2)", "+1.25e2"),
            ("DOUBLE", "0x1.0p0"),
            ("FLOAT", "1.25f"),
            ("DOUBLE", "NaN"),
            ("DOUBLE", "-Infinity"),
            ("DOUBLE", " 1.5 "),
            ("DATE", "2024-1-1"),
            ("DATE", "0"),
            ("DATE", "2147483647"),
            ("DATE", "2024-01"),
            ("DATE", "2024-01-01 12:00:00"),
            ("DATE", "0000-02-29"),
            ("TIME", "1:2:3"),
            ("TIME", "0"),
            ("TIME", "2147483647"),
            ("TIMESTAMP(3)", "2024-01-01"),
            ("TIMESTAMP(9)", "2024-01-01 12:00:00.123456789"),
            ("TIMESTAMP(3)", "2024-1-1 1:2:3"),
            ("TIMESTAMP(3)", "1700000000000"),
            ("TIMESTAMP(3)", "9223372036854775807"),
            # The epoch path supports precision 0, 3, 6 and 9; a bare
            # TIMESTAMP has precision 6.
            ("TIMESTAMP(0)", "1700000000000"),
            ("TIMESTAMP(9)", "1700000000000"),
            ("TIMESTAMP", "1700000000000"),
            ("TIMESTAMP(3) NOT NULL", "1700000000000"),
            # Other precisions still take string timestamps.
            ("TIMESTAMP(2)", "2024-01-01 12:00:00.12"),
            ("STRING", "hello"),
            ("STRING", "''"),
            ("STRING", "'abc"),
            # Epoch fast paths: StringUtils.isNumeric allows a leading '-'.
            ("DATE", "-1"),
            ("DATE", "-2147483648"),
            ("TIME", "-1"),
            ("TIMESTAMP(3)", "-100"),
            ("TIMESTAMP(3)", "-9223372036854775808"),
            # DateTimeUtils.parseTime does not bound the components and takes
            # an optional timezone suffix.
            ("TIME", "24:00:00"),
            ("TIME", "99:00:00"),
            ("TIME", "12:99:00"),
            ("TIME", "12:00:99"),
            ("TIME", "12"),
            ("TIME", "12:30"),
            ("TIME", "12:00:00+01:00"),
            ("TIME", "12:30+01"),
            ("TIME", "12+01"),
            ("TIME", "12:00:00.9999999999"),
            # appendFraction has a minimum width of 0, so a bare '.' parses.
            ("TIME", "12:00:00."),
            ("TIMESTAMP(3)", "2024-01-01 12:00:00."),
            ("TIMESTAMP(3)", "2024-01-01T12:00"),
            # The SMART resolver clamps the day to the end of the month.
            ("TIMESTAMP(3)", "2024-02-30"),
            ("TIMESTAMP(3)", "2023-02-29"),
            ("TIMESTAMP(3)", "2024-04-31"),
            # It also reads 24:00 as midnight of the following day.
            ("TIMESTAMP(3)", "2024-01-01 24:00:00"),
            ("TIMESTAMP(3)", "2024-12-31 24:00:00.000"),
            ("TIMESTAMP(3)", "2024-02-31 24:00:00."),
            ("TIMESTAMP(3)", "2024-01-01T24:00"),
            ("TIMESTAMP_LTZ(3)", "2024-01-01 24:00:00"),
            ("TIMESTAMP(3) WITH LOCAL TIME ZONE", "2024-01-01 24:00:00"),
            # 'yyyy' takes more than four digits only after a '+'.
            ("TIMESTAMP(3)", "+12345-01-01"),
            ("TIMESTAMP(3)", "+02024-01-01"),
            ("TIMESTAMP(3)", "+999999999-12-31"),
            ("TIMESTAMP(3)", "+999999999-12-30 24:00:00"),
            # BigDecimal accepts digits from JDK 8 Character.digit, including
            # Arabic-Indic and fullwidth. Out-of-precision values become a null
            # default rather than failing. Exponent digits use the same set.
            ("DECIMAL(10, 2)", "١.٢"),
            ("DECIMAL(10, 2)", "١٢.٥"),
            ("DECIMAL(10, 2)", "١e١"),
            ("DECIMAL(10, 2)", "١e٠٢"),
            ("DECIMAL(10, 2)", "１２.５"),
            ("DECIMAL(10, 2)", "12345678901"),
            ("DECIMAL(10, 2)", "1e100000"),
            ("DECIMAL(10, 2)", "1e-100000"),
            # A zero never needs a power of ten to rescale.
            ("DECIMAL(10, 2)", "0e-2147483645"),
            ("DECIMAL(10, 2)", "0e2147483645"),
            ("DECIMAL(10, 2)", "1e" + "0" * 5000 + "2"),
        ]
        for type_name, value in cases:
            with self.subTest(type_name=type_name, value=value):
                validate_default_value(AtomicType(type_name), value)

    def test_rejects_scalar_defaults_java_rejects(self):
        cases = [
            ("TINYINT", "128"),
            ("SMALLINT", "32768"),
            ("INT", "2147483648"),
            ("INT", " 10 "),
            ("INT", "10\n"),
            ("INT", "１２"),
            ("DOUBLE", "1_000"),
            ("FLOAT", "inf"),
            ("DOUBLE", "nan"),
            ("DOUBLE", "\u00a01.5\u00a0"),
            ("DECIMAL(10, 2)", "NaN"),
            ("DECIMAL(10, 2)", "Infinity"),
            ("DECIMAL(10, 2)", "1_000"),
            ("DECIMAL(10, 2)", " 1.25 "),
            # Python \d accepts digits JDK 8 Character.digit(char, 10) rejects:
            # U+1D7D9 is a surrogate pair, and Sinhala U+0DE7 arrived after
            # Unicode 6.2. The same applies when the digit is in the exponent.
            ("DECIMAL(10, 2)", "𝟙"),
            ("DECIMAL(10, 2)", "෧"),
            ("DECIMAL(10, 2)", "1e𝟙"),
            ("DECIMAL(10, 2)", "1e෧"),
            # BigDecimal(String) needs the exponent and the scale in int range.
            ("DECIMAL(10, 2)", "1e2147483648"),
            ("DECIMAL(10, 2)", "1e-2147483648"),
            ("DECIMAL(10, 2)", "1.5e-2147483647"),
            ("DECIMAL(10, 2)", "0e-2147483648"),
            ("DECIMAL(10, 2)", "1e12345678901"),
            # setScale cannot build the power of ten needed to rescale these.
            ("DECIMAL(10, 2)", "1e2147483647"),
            ("DECIMAL(10, 2)", "1e-2147483646"),
            ("DECIMAL(10, 2)", "1e536870918"),
            ("DECIMAL(10, 2)", "1e-536870922"),
            ("DATE", "2147483648"),
            ("DATE", "2024-13"),
            ("DATE", "2023-02-29 12:00:00"),
            ("TIME", "2147483648"),
            # parseTime searches the whole string for ':', so the offset's
            # colon is taken as the second separator.
            ("TIME", "12:30+01:00"),
            ("TIME", "12+01:00"),
            ("TIME", "12:30:00+01:00:00"),
            ("TIMESTAMP(3)", "9223372036854775808"),
            ("TIMESTAMP(3)", " 1700000000000 "),
            ("TIMESTAMP(3)", "not-a-timestamp"),
            ("TIMESTAMP_LTZ(3)", "1700000000000"),
            # The type string Java writes for TIMESTAMP_LTZ has no epoch path.
            ("TIMESTAMP(3) WITH LOCAL TIME ZONE", "1700000000000"),
            # isNumeric rejects a bare sign, a '+' sign and out-of-range values.
            ("DATE", "+1"),
            ("DATE", "-"),
            ("DATE", "-2147483649"),
            ("TIMESTAMP(3)", "+1"),
            ("TIMESTAMP(3)", "-9223372036854775809"),
            # fromMillisToTimestamp throws for any other precision.
            ("TIMESTAMP(2)", "1700000000000"),
            ("TIMESTAMP(1)", "-1"),
            ("TIMESTAMP(7)", "0"),
            # Java strips a lone quote with substring(1, 0), which throws.
            ("STRING", "'"),
            ("CHAR(1)", "'"),
            ("BYTES", "'"),
            # TIMESTAMP still bounds month, day and the time components, and
            # the formatter reads 'yyyy' as an era year, so 0000 fails.
            ("TIMESTAMP(3)", "2024-13-01"),
            ("TIMESTAMP(3)", "2024-01-32"),
            ("TIMESTAMP(3)", "2024-01-00"),
            ("TIMESTAMP(3)", "0000-01-01"),
            ("TIMESTAMP(3)", "2024-01-01 25:00:00"),
            ("TIMESTAMP(3)", "2024-01-01 12:60:00"),
            ("TIMESTAMP(3)", "2024-01-01 12:00:60"),
            # A space form needs hour:minute:second, 'T' needs hour:minute.
            ("TIMESTAMP(3)", "2024-01-01 12:00"),
            ("TIMESTAMP(3)", "2024-01"),
            ("TIMESTAMP(3)", "2024-01-01\n"),
            ("TIMESTAMP(3)", "2024-01-01 12:00:00.9999999999"),
            # 24:00 is only midnight, and not past the last representable day.
            ("TIMESTAMP(3)", "2024-01-01 24:00:01"),
            ("TIMESTAMP(3)", "2024-01-01 24:00:00.001"),
            ("TIMESTAMP(3)", "2024-01-01T24:01"),
            ("TIMESTAMP(3)", "+999999999-12-31 24:00:00"),
            # Years need '+' to exceed four digits and must fit an era year.
            ("TIMESTAMP(3)", "12345-01-01"),
            ("TIMESTAMP(3)", "+2024-01-01"),
            ("TIMESTAMP(3)", "-2024-01-01"),
            ("TIMESTAMP(3)", "+00000-01-01"),
            ("TIMESTAMP(3)", "+1000000000-01-01"),
            ("TIMESTAMP(3)", "+00000000000000002024-01-01"),
            # The formatter only reads ASCII digits.
            ("TIMESTAMP(3)", "２０２４-０１-０１ ００:００:００"),
            ("TIMESTAMP(3)", "2024-01-01 ００:００:００"),
            ("TIMESTAMP(3)", "2024-01-01 00:00:00.５"),
            ("TIMESTAMP(3)", "٢٠٢٤-٠١-٠١"),
            ("TIMESTAMP_LTZ(3)", "２０２４-０１-０１ ００:００:００"),
        ]
        for type_name, value in cases:
            with self.subTest(type_name=type_name, value=value):
                with self.assertRaisesRegex(
                        RuntimeError, "Unsupported default value"):
                    validate_default_value(AtomicType(type_name), value)

    def test_invalid_defaults_do_not_commit_schema(self):
        cases = [
            ("INT", " 10 "),
            ("DOUBLE", "1_000"),
            ("DECIMAL(10, 2)", "NaN"),
            ("TIMESTAMP(3)", "9223372036854775808"),
            ("TIME", "12:30+01:00"),
            ("TIMESTAMP(3)", "２０２４-０１-０１ ００:００:００"),
            ("DECIMAL(10, 2)", "1e2147483648"),
            ("DECIMAL(10, 2)", "𝟙"),
            ("DECIMAL(10, 2)", "෧"),
            ("TIMESTAMP(2)", "1700000000000"),
            ("STRING", "'"),
        ]
        manager = SchemaManager(self.file_io, f"{self.temp_dir}/invalid_defaults")
        manager.create_table(Schema(fields=[
            DataField(i, f"c{i}", AtomicType(type_name))
            for i, (type_name, _) in enumerate(cases)
        ]))
        for i, (type_name, value) in enumerate(cases):
            with self.subTest(type_name=type_name, value=value):
                with self.assertRaisesRegex(RuntimeError, "Unsupported default value"):
                    manager.commit_changes([
                        UpdateColumnDefaultValue([f"c{i}"], value),
                    ])
                self.assertEqual(0, manager.latest().id)
                self.assertIsNone(manager.latest().fields[i].default_value)

    def test_rejects_collection_defaults(self):
        with self.assertRaisesRegex(RuntimeError, "scalar defaults only"):
            self.manager.commit_changes([
                UpdateColumnDefaultValue(["values"], "[1, 2]"),
            ])
        self.assertIsNone(self._field("values").default_value)
        self.assertEqual(0, self.manager.latest().id)


class TestOssSchemaLookup(unittest.TestCase):
    def setUp(self):
        from unittest.mock import Mock
        from pypaimon.filesystem.oss_file_io import OssFileIO

        self.io = Mock(spec=OssFileIO)
        self.io._legacy_oss_mode.return_value = False
        self.manager = SchemaManager(self.io, "oss://test/table")
        self.io.list_status.return_value = [Mock(path="schema/schema-2"), Mock(path="schema/schema-10")]

    def test_latest_reads_listed_version_once(self):
        with patch.object(TableSchema, 'from_json', return_value=object()) as decode:
            self.assertIs(self.manager.latest(), self.manager.latest())
            decode.assert_called_once()
        self.assertEqual(2, self.io.list_status.call_count)
        self.io.read_file_utf8.assert_called_once_with('oss://test/table/schema/schema-10')
        self.io.exists.assert_not_called()

    def test_other_schemes_keep_directory_probe(self):
        from unittest.mock import Mock

        io = Mock(spec=FileIO)
        io.exists.return_value = False
        local = SchemaManager(io, "file:///tmp/table")
        with patch.dict("sys.modules", {"pypaimon.filesystem.oss_file_io": None}):
            self.assertIsNone(local.latest())
        io.exists.assert_called_once_with('file:///tmp/table/schema')
        io.list_status.assert_not_called()

    def test_explicit_schema_id_still_checks_existence(self):
        self.io.exists.return_value = False
        self.assertIsNone(self.manager.get_schema(10))
        self.io.exists.assert_called_once_with('oss://test/table/schema/schema-10')
        self.io.read_file_utf8.assert_not_called()

    def test_missing_and_concurrently_removed_schema(self):
        self.io.read_file_utf8.side_effect = FileNotFoundError()
        self.assertIsNone(self.manager.latest())
        self.assertEqual({}, self.manager.schema_cache)
        self.io.read_file_utf8.side_effect = PermissionError()
        with self.assertRaises(RuntimeError):
            self.manager.latest()
        self.io.list_status.return_value = []
        self.assertIsNone(self.manager.latest())
        self.io.exists.assert_not_called()

    def test_legacy_oss_missing_directory(self):
        self.io._legacy_oss_mode.return_value = True
        self.io.exists.return_value = False
        self.assertIsNone(self.manager.latest())
        self.io.list_status.assert_not_called()


if __name__ == '__main__':
    unittest.main()
