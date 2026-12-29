#!/usr/bin/env python3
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

from pypaimon.tests.commit_utils import python_commit
import json
import time
import unittest
import uuid
from dataclasses import replace
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon import Schema
from pypaimon.execution.python.rest.api_response import CommitTableResponse
from pypaimon.common.options import Options
from pypaimon.execution.python.rest.rest_exception import NoSuchResourceException
from pypaimon.catalog.catalog_context import CatalogContext
from pypaimon.catalog.catalog_exception import TableNotExistException
from pypaimon.catalog.rest.rest_catalog import RESTCatalog
from pypaimon.common.identifier import Identifier
from pypaimon.common.json_util import JSON
from pypaimon.snapshot.snapshot import Snapshot
from pypaimon.snapshot.snapshot_commit import PartitionStatistics
from pypaimon.tests.rest.rest_base_test import RESTBaseTest


class TestRESTCatalogCommitSnapshot(unittest.TestCase):

    def setUp(self):
        """Set up test fixtures."""
        # Create mock options for testing
        self.test_options = {
            "warehouse": "s3://test-bucket/warehouse",
            "uri": "http://localhost:8080",
            "authentication.type": "none"
        }

        # Create mock CatalogContext
        self.catalog_context = CatalogContext.create_from_options(Options(self.test_options))

        # Create test identifier
        self.identifier = Identifier.create("test_db", "test_table")

        # Create test snapshot
        self.test_snapshot = Snapshot(
            version=3,
            id=1,
            schema_id=0,
            base_manifest_list="manifest-list-1",
            delta_manifest_list="manifest-list-1",
            total_record_count=1,
            delta_record_count=1,
            commit_user="test_user",
            commit_identifier=12345,
            commit_kind="APPEND",
            time_millis=int(time.time() * 1000)
        )

        # Create test statistics
        self.test_statistics = [
            PartitionStatistics.create({"partition": "2024-01-01"}, 1000, 5)
        ]

    def test_rest_catalog_supports_version_management(self):
        """Test that RESTCatalog supports version management."""
        with patch('pypaimon.execution.python.catalog.rest_catalog.RESTApi') as mock_rest_api:
            # Configure mock
            mock_api_instance = Mock()
            mock_api_instance.options = self.test_options
            mock_rest_api.return_value = mock_api_instance

            # Create RESTCatalog
            catalog = RESTCatalog(self.catalog_context)

            # Verify supports version management
            self.assertTrue(catalog.supports_version_management())

    def test_rest_catalog_commit_snapshot_success(self):
        """Test successful snapshot commit."""
        with patch('pypaimon.execution.python.catalog.rest_catalog.RESTApi') as mock_rest_api:
            # Configure mock
            mock_api_instance = Mock()
            mock_api_instance.options = self.test_options
            mock_api_instance.commit_snapshot.return_value = True
            mock_rest_api.return_value = mock_api_instance

            # Create RESTCatalog
            catalog = RESTCatalog(self.catalog_context)

            # Test commit snapshot
            result = catalog.commit_snapshot(
                self.identifier,
                "test-uuid",
                "base-snapshot-uuid",
                self.test_snapshot,
                self.test_statistics
            )

            # Verify result
            self.assertTrue(result)

            # Verify API was called correctly
            mock_api_instance.commit_snapshot.assert_called_once_with(
                self.identifier,
                "test-uuid",
                "base-snapshot-uuid",
                self.test_snapshot,
                self.test_statistics
            )

    def test_rest_catalog_commit_snapshot_table_not_exist(self):
        """Test snapshot commit when table doesn't exist."""
        with patch('pypaimon.execution.python.catalog.rest_catalog.RESTApi') as mock_rest_api:
            # Configure mock to raise NoSuchResourceException
            mock_api_instance = Mock()
            mock_api_instance.options = self.test_options
            mock_api_instance.commit_snapshot.side_effect = NoSuchResourceException("Table", None, "not found")
            mock_rest_api.return_value = mock_api_instance

            # Create RESTCatalog
            catalog = RESTCatalog(self.catalog_context)

            # Test commit snapshot with table not exist
            with self.assertRaises(TableNotExistException):
                catalog.commit_snapshot(
                    self.identifier,
                    "test-uuid",
                    "base-snapshot-uuid",
                    self.test_snapshot,
                    self.test_statistics
                )

    def test_rest_catalog_commit_snapshot_api_error(self):
        """Test snapshot commit with API error."""
        with patch('pypaimon.execution.python.catalog.rest_catalog.RESTApi') as mock_rest_api:
            # Configure mock to raise generic exception
            mock_api_instance = Mock()
            mock_api_instance.options = self.test_options
            mock_api_instance.commit_snapshot.side_effect = RuntimeError("API Error")
            mock_rest_api.return_value = mock_api_instance

            # Create RESTCatalog
            catalog = RESTCatalog(self.catalog_context)

            # Test commit snapshot with API error
            with self.assertRaises(RuntimeError) as context:
                catalog.commit_snapshot(
                    self.identifier,
                    "test-uuid",
                    "base-snapshot-uuid",
                    self.test_snapshot,
                    self.test_statistics
                )

            # Verify error message contains table name
            self.assertIn("test_db.test_table", str(context.exception))

    def test_commit_table_request_creation(self):
        """Test CommitTableRequest creation."""
        from pypaimon.execution.python.rest.api_request import CommitTableRequest

        request = CommitTableRequest(
            table_id="test-uuid",
            base_snapshot_uuid="base-snapshot-uuid",
            snapshot=self.test_snapshot,
            statistics=self.test_statistics
        )

        # Verify request fields
        self.assertEqual(request.table_id, "test-uuid")
        self.assertEqual(request.base_snapshot_uuid, "base-snapshot-uuid")
        self.assertEqual(request.snapshot, self.test_snapshot)
        self.assertEqual(request.statistics, self.test_statistics)

        legacy_request = json.loads(JSON.to_json(request))
        legacy_request.pop("baseSnapshotUuid")
        self.assertIsNone(
            JSON.from_json(
                json.dumps(legacy_request), CommitTableRequest
            ).base_snapshot_uuid
        )

    def test_snapshot_uuid_round_trip_and_legacy_compatibility(self):
        snapshot_uuid = self.test_snapshot.uuid
        self.assertEqual(str(uuid.UUID(snapshot_uuid)), snapshot_uuid)
        self.assertEqual(
            snapshot_uuid,
            JSON.from_json(JSON.to_json(self.test_snapshot), Snapshot).uuid,
        )

        legacy_snapshot = json.loads(JSON.to_json(self.test_snapshot))
        legacy_snapshot.pop("uuid")
        self.assertIsNone(
            JSON.from_json(json.dumps(legacy_snapshot), Snapshot).uuid
        )

    def test_commit_table_response_creation(self):
        """Test CommitTableResponse creation."""
        from pypaimon.execution.python.rest.api_response import CommitTableResponse

        # Test successful response
        success_response = CommitTableResponse(success=True)
        self.assertTrue(success_response.is_success())

        # Test failed response
        failed_response = CommitTableResponse(success=False)
        self.assertFalse(failed_response.is_success())

    def test_rest_api_commit_snapshot(self):
        """Test RESTApi commit_snapshot method."""
        from pypaimon.execution.python.rest.rest_api import RESTApi

        with patch('pypaimon.execution.python.rest.client.HttpClient') as mock_client_class:
            # Configure mock
            mock_client = Mock()
            mock_response = CommitTableResponse(success=True)
            mock_client.post_with_response_type.return_value = mock_response
            mock_client_class.return_value = mock_client

            # Create RESTApi with mocked client
            with patch('pypaimon.execution.python.rest.auth.AuthProviderFactory.create_auth_provider'):
                api = RESTApi(self.test_options, config_required=False)
                api.client = mock_client

                # Test commit snapshot
                result = api.commit_snapshot(
                    self.identifier,
                    "test-uuid",
                    "base-snapshot-uuid",
                    self.test_snapshot,
                    self.test_statistics
                )

                # Verify result
                self.assertTrue(result)

                # Verify client was called correctly
                mock_client.post_with_response_type.assert_called_once()
                request = mock_client.post_with_response_type.call_args[0][1]
                self.assertEqual(
                    request.base_snapshot_uuid, "base-snapshot-uuid"
                )


class TestRESTCommit(RESTBaseTest):

    def test_commit_snapshot_checks_base_uuid(self):
        latest = self.table.snapshot_manager().get_latest_snapshot()
        next_snapshot = replace(
            latest,
            id=latest.id + 1,
            uuid=str(uuid.uuid4()),
        )
        table_uuid = self.table.catalog_environment.uuid

        self.assertFalse(
            self.rest_catalog.commit_snapshot(
                self.table.identifier,
                table_uuid,
                "wrong-base-snapshot-uuid",
                next_snapshot,
                [],
            )
        )
        self.assertEqual(
            latest.id,
            self.table.snapshot_manager().get_latest_snapshot().id,
        )
        self.assertTrue(
            self.rest_catalog.commit_snapshot(
                self.table.identifier,
                table_uuid,
                latest.uuid,
                next_snapshot,
                [],
            )
        )
        self.assertEqual(
            next_snapshot,
            self.table.snapshot_manager().get_latest_snapshot(),
        )

    def test_multiple_row_tracking_commits_preserve_all_rows(self):
        pa_schema = pa.schema([('id', pa.int32())])
        schema = Schema.from_pyarrow_schema(
            pa_schema,
            options={
                'row-tracking.enabled': 'true',
                'data-evolution.enabled': 'true',
            })
        table_name = 'default.test_row_tracking_commits'
        self.rest_catalog.create_table(table_name, schema, False)
        table = self.rest_catalog.get_table(table_name)

        for values in ([1, 2, 3], [4, 5, 6]):
            write_builder = table.new_batch_write_builder()
            table_write = write_builder.new_write()
            table_commit = write_builder.new_commit()
            table_write.write_arrow(
                pa.Table.from_pydict({'id': values}, schema=pa_schema))
            table_commit.commit(table_write.prepare_commit())
            table_write.close()
            table_commit.close()

        read_builder = table.new_read_builder()
        actual = read_builder.new_read().to_arrow(
            read_builder.new_scan().plan().splits())
        self.assertEqual(actual.num_rows, 6)
        self.assertEqual(
            sorted(actual.column('id').to_pylist()), [1, 2, 3, 4, 5, 6])

    @pytest.mark.python_only
    def test_commit_succeeded_on_server_but_client_fails(self):
        pa_schema = pa.schema([('id', pa.int32()), ('name', pa.string())])
        opts = {
            'bucket': '1',
            'file.format': 'parquet',
            'commit.max-retries': '0',
            'commit.timeout': '1000',
        }
        schema = Schema.from_pyarrow_schema(
            pa_schema, partition_keys=['id'], options=opts)
        self.rest_catalog.create_table('default.test_abort_bug', schema, False)
        table = self.rest_catalog.get_table('default.test_abort_bug')

        tw = table.new_batch_write_builder().new_write()
        tc = table.new_batch_write_builder().new_commit()
        data = pa.Table.from_pydict(
            {'id': [1, 2, 3], 'name': ['a', 'b', 'c']}, schema=pa_schema)
        tw.write_arrow(data)
        cm = tw.prepare_commit()

        real_commit = python_commit(tc).file_store_commit.snapshot_commit.commit

        def commit_then_raise(base_snapshot_uuid, sn, st):
            real_commit(base_snapshot_uuid, sn, st)
            raise RuntimeError("simulated")

        with patch.object(python_commit(tc).file_store_commit.snapshot_commit, 'commit', side_effect=commit_then_raise):
            with self.assertRaises(RuntimeError):
                tc.commit(cm)
        tw.close()
        tc.close()

        # We no longer abort on failure. Data was committed on server.
        rb = table.new_read_builder()
        actual = rb.new_read().to_arrow(rb.new_scan().plan().splits())
        self.assertEqual(actual.num_rows, 3)
        self.assertEqual(actual.column('id').to_pylist(), [1, 2, 3])
        self.assertEqual(actual.column('name').to_pylist(), ['a', 'b', 'c'])


if __name__ == '__main__':
    unittest.main()
