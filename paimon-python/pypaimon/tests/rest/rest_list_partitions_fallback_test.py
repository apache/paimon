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

import pytest

from pypaimon import Schema
from pypaimon.api.rest_exception import NotImplementedException
from pypaimon.catalog.catalog_exception import TableNotExistException
from pypaimon.common.identifier import Identifier
from pypaimon.tests.rest.rest_base_test import RESTBaseTest


class RESTListPartitionsFallbackTest(RESTBaseTest):
    """When the REST server does not implement partition listing, the catalog
    must fall back to computing partitions from the table's own metadata,
    mirroring the Java RESTCatalog."""

    def _create_partitioned_table(self, name):
        schema = Schema.from_pyarrow_schema(self.pa_schema, partition_keys=['dt'])
        self.rest_catalog.create_table(name, schema, False)
        table = self.rest_catalog.get_table(name)
        write_builder = table.new_batch_write_builder()
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        table_write.write_arrow(self.expected)
        table_commit.commit(table_write.prepare_commit())
        table_write.close()
        table_commit.close()
        return Identifier.from_string(name)

    def _make_endpoint_not_implemented(self):
        from pypaimon.api.api_response import ErrorResponse
        response = self.server._mock_response(ErrorResponse(None, None, "partition listing not implemented", 501), 501)
        self.server._table_partitions_handle = lambda *_: response

    def _create_format_table(self, name):
        schema = Schema.from_pyarrow_schema(
            self.pa_schema,
            partition_keys=['dt'],
            options={"type": "format-table", "file.format": "parquet"})
        self.rest_catalog.create_table(name, schema, False)
        table = self.rest_catalog.get_table(name)
        write_builder = table.new_batch_write_builder()
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        table_write.write_arrow(self.expected)
        table_commit.commit(table_write.prepare_commit())
        table_write.close()
        table_commit.close()
        return Identifier.from_string(name)

    def test_falls_back_to_metadata(self):
        identifier = self._create_partitioned_table('default.parts_fallback')
        self._make_endpoint_not_implemented()

        result = self.rest_catalog.list_partitions_paged(identifier)

        specs = sorted(tuple(sorted(p.spec.items())) for p in result.elements)
        self.assertEqual(specs, [(('dt', 'p1'),), (('dt', 'p2'),)])
        # Stats come from the manifests, not zero placeholders.
        by_dt = {p.spec['dt']: p for p in result.elements}
        self.assertEqual(by_dt['p1'].record_count, 4)
        self.assertEqual(by_dt['p2'].record_count, 4)
        for p in result.elements:
            self.assertGreater(p.file_count, 0)

    def test_format_table_has_no_paimon_system_tables_or_partition_truncation(self):
        identifier = self._create_format_table('default.parts_format')
        with self.assertRaises(TableNotExistException):
            self.rest_catalog.get_table('default.parts_format$files')
        with self.assertRaisesRegex(ValueError, "drop_partitions is not supported"):
            self.rest_catalog.drop_partitions(identifier, [{"dt": "p1"}])

    @pytest.mark.execution_defaults
    def test_unmanaged_format_partitions_discovered_from_directories(self):
        identifier = self._create_format_table('default.parts_unmanaged_format')
        self._make_endpoint_not_implemented()
        result = self.rest_catalog.list_partitions_paged(identifier)
        self.assertEqual(sorted(p.spec['dt'] for p in result.elements), ['p1', 'p2'])

    def test_python_format_table_still_raises(self):
        # The Python manifest fallback cannot list a Format Table's directories.
        from pypaimon.catalog.rest.rest_catalog import RESTCatalog
        identifier = self._create_format_table('default.parts_fallback_format')
        self._make_endpoint_not_implemented()
        catalog = RESTCatalog(self.rest_catalog.context, config_required=False)
        with self.assertRaises(NotImplementedException):
            catalog.list_partitions_paged(identifier)

    def test_managed_format_partitions_require_server_listing(self):
        identifier = Identifier.from_string('default.managed_format')
        schema = Schema.from_pyarrow_schema(
            self.pa_schema, partition_keys=['dt'],
            options={'type': 'format-table', 'file.format': 'parquet', 'metastore.partitioned-table': 'true'})
        self.rest_catalog.create_table(identifier, schema, False)
        self._make_endpoint_not_implemented()
        with self.assertRaises(NotImplementedException):
            self.rest_catalog.list_partitions_paged(identifier)

    def test_fallback_pattern_and_pagination(self):
        identifier = self._create_partitioned_table('default.parts_fallback_paged')
        self._make_endpoint_not_implemented()

        from pypaimon.catalog.rust_catalog import RustCatalog
        if isinstance(self.rest_catalog, RustCatalog):
            # Java's REST fallback returns the full filesystem listing in one page.
            result = self.rest_catalog.list_partitions_paged(
                identifier, max_results=1, partition_name_pattern="dt=p1")
            self.assertEqual(sorted(p.spec['dt'] for p in result.elements), ['p1', 'p2'])
            self.assertIsNone(result.next_page_token)
            return

        only_p1 = self.rest_catalog.list_partitions_paged(
            identifier, partition_name_pattern="dt=p1")
        self.assertEqual([p.spec for p in only_p1.elements], [{"dt": "p1"}])

        first = self.rest_catalog.list_partitions_paged(identifier, max_results=1)
        self.assertEqual(len(first.elements), 1)
        self.assertIsNotNone(first.next_page_token)
        second = self.rest_catalog.list_partitions_paged(
            identifier, max_results=1, page_token=first.next_page_token)
        self.assertEqual(len(second.elements), 1)
        self.assertIsNone(second.next_page_token)
        self.assertNotEqual(first.elements[0].spec, second.elements[0].spec)
