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

import json
import logging
import unittest
import uuid
from unittest.mock import Mock

from pypaimon.execution.python.rest.api_response import ConfigResponse
from pypaimon.execution.python.rest.auth import BearTokenAuthProvider
from pypaimon.execution.python.rest.rest_api import RESTApi
from pypaimon.execution.python.rest.token_loader import DLFToken, DLFTokenLoaderFactory
from pypaimon.execution.python.rest.table_metadata import TableMetadata
from pypaimon.common.options import Options
from pypaimon.execution.python.common.options import CatalogOptions
from pypaimon.common.identifier import Identifier
from pypaimon.common.json_util import JSON
from pypaimon.schema.data_types import (ArrayType, AtomicInteger, AtomicType,
                                        DataField, DataTypeParser, MapType,
                                        RowType, VectorType)
from pypaimon.schema.schema import Schema
from pypaimon.schema.schema_change import SchemaChange
from pypaimon.schema.table_schema import TableSchema
from pypaimon.tests.rest.rest_server import RESTCatalogServer


class ApiTest(unittest.TestCase):

    def test_resource_names_match_java_form_url_encoding(self):
        from pypaimon.execution.python.rest.rest_util import RESTUtil
        from pypaimon.execution.python.rest.resource_paths import ResourcePaths

        # Golden values from Java URLEncoder / URLDecoder, not from Python's
        # encoder. Spaces and literal '+' characters must remain distinct.
        cases = [
            ("a b", "a+b"),
            ("a+b", "a%2Bb"),
            ("t$branch_ dev ", "t%24branch_+dev+"),
            ("*~/.?&=", "*%7E%2F.%3F%26%3D"),
            ("分支", "%E5%88%86%E6%94%AF"),
        ]
        for value, encoded in cases:
            with self.subTest(value=value):
                self.assertEqual(RESTUtil.encode_string(value), encoded)
                self.assertEqual(RESTUtil.decode_string(encoded), value)
                self.assertEqual(ResourcePaths("test").table("db", value),
                                 "/v1/test/databases/db/tables/" + encoded)

    def test_parse_data(self):
        simple_type_test_cases = [
            "DECIMAL",
            "DECIMAL(5)",
            "DECIMAL(10, 2)",
            "DECIMAL(38, 18)",
            "VARBINARY",
            "VARBINARY(100)",
            "VARBINARY(1024)",
            "BYTES",
            "VARCHAR(255)",
            "CHAR(10)",
            "INT",
            "BOOLEAN"
        ]
        for type_str in simple_type_test_cases:
            data_type = DataTypeParser.parse_data_type(type_str)
            self.assertEqual(data_type.nullable, True)
            self.assertEqual(data_type.type, type_str)
        field_id = AtomicInteger(0)
        simple_type = DataTypeParser.parse_data_type("VARCHAR(32)")
        self.assertEqual(simple_type.nullable, True)
        self.assertEqual(simple_type.type, 'VARCHAR(32)')

        array_json = {
            "type": "ARRAY",
            "element": "INT"
        }
        array_type = DataTypeParser.parse_data_type(array_json, field_id)
        self.assertEqual(array_type.element.type, 'INT')

        map_json = {
            "type": "MAP",
            "key": "STRING",
            "value": "INT"
        }
        map_type = DataTypeParser.parse_data_type(map_json, field_id)
        self.assertEqual(map_type.key.type, 'STRING')
        self.assertEqual(map_type.value.type, 'INT')
        row_json = {
            "type": "ROW",
            "fields": [
                {
                    "name": "id",
                    "type": "BIGINT",
                    "description": "Primary key"
                },
                {
                    "name": "name",
                    "type": "VARCHAR(100)",
                    "description": "User name"
                },
                {
                    "name": "scores",
                    "type": {
                        "type": "ARRAY",
                        "element": "DOUBLE"
                    }
                }
            ]
        }

        row_type: RowType = DataTypeParser.parse_data_type(row_json, AtomicInteger(0))
        self.assertEqual(row_type.fields[0].type.type, 'BIGINT')
        self.assertEqual(row_type.fields[1].type.type, 'VARCHAR(100)')

        complex_json = {
            "type": "ARRAY",
            "element": {
                "type": "MAP",
                "key": "STRING",
                "value": {
                    "type": "ROW",
                    "fields": [
                        {"name": "count", "type": "BIGINT"},
                        {"name": "percentage", "type": "DOUBLE"}
                    ]
                }
            }
        }

        complex_type: ArrayType = DataTypeParser.parse_data_type(complex_json, field_id)
        element_type: MapType = complex_type.element
        value_type: RowType = element_type.value
        self.assertEqual(value_type.fields[0].type.type, 'BIGINT')
        self.assertEqual(value_type.fields[1].type.type, 'DOUBLE')

        vector_json = {
            "type": "VECTOR",
            "element": "BOOLEAN NOT NULL",
            "length": 7
        }
        vector_type: VectorType = DataTypeParser.parse_data_type(vector_json, field_id)
        self.assertTrue(vector_type.nullable)
        self.assertEqual(vector_type.element.type, "BOOLEAN")
        self.assertFalse(vector_type.element.nullable)
        self.assertEqual(vector_type.length, 7)

    def test_get_table_response_database(self):
        from pypaimon.execution.python.rest.api_response import GetTableResponse
        from pypaimon.schema.schema import Schema

        # JSON as the Java server sends it
        parsed = JSON.from_json(
            '{"id": "id", "database": "db", "name": "t", "path": "path", "isExternal": false, '
            '"schemaId": 0, "schema": {"fields": [], "partitionKeys": [], "primaryKeys": [], '
            '"options": {}, "comment": null}}', GetTableResponse)
        self.assertEqual(parsed.get_database(), 'db')
        self.assertEqual(parsed.get_name(), 't')
        self.assertEqual(json.loads(JSON.to_json(parsed))['database'], 'db')

        response = GetTableResponse('id', 't', 'path', False, 0, Schema())
        self.assertNotIn('database', json.loads(JSON.to_json(response)))

    def test_api(self):
        """Example usage of RESTCatalogServer"""
        # Setup logging
        logging.basicConfig(level=logging.INFO)

        # Create config
        config = ConfigResponse(defaults={"prefix": "mock-test"})
        token = str(uuid.uuid4())
        # Create server
        server = RESTCatalogServer(
            data_path="/tmp/test_warehouse",
            auth_provider=BearTokenAuthProvider(token),
            config=config,
            warehouse="test_warehouse"
        )
        try:
            # Start server
            server.start()
            print(f"Server started at: {server.get_url()}")
            test_databases = {
                "default": server.mock_database("default", {"env": "test"}),
                "test_db1": server.mock_database("test_db1", {"env": "test"}),
                "test_db2": server.mock_database("test_db2", {"env": "test"}),
                "prod_db": server.mock_database("prod_db", {"env": "prod"})
            }
            data_fields = [
                DataField(0, "name", AtomicType('INT'), 'desc  name'),
                DataField(1, "arr11", ArrayType(True, AtomicType('INT')), 'desc  arr11'),
                DataField(2, "map11", MapType(False, AtomicType('INT'),
                                              MapType(False, AtomicType('INT'), AtomicType('INT'))),
                          'desc  arr11'),
            ]
            schema = TableSchema(TableSchema.CURRENT_VERSION, len(data_fields), data_fields, len(data_fields),
                                 [], [], {}, "")
            test_tables = {
                "default.user": TableMetadata(uuid=str(uuid.uuid4()), is_external=True, schema=schema),
            }
            server.table_metadata_store.update(test_tables)
            server.database_store.update(test_databases)
            options = {
                'uri': f"http://localhost:{server.port}",
                'warehouse': 'test_warehouse',
                'dlf.region': 'cn-hangzhou',
                "token.provider": "bear",
                'token': token
            }
            rest_api = RESTApi(options)
            self.assertSetEqual(set(rest_api.list_databases()), {*test_databases})
            self.assertEqual(rest_api.get_database('default'), test_databases.get('default'))
            table = rest_api.get_table(Identifier.from_string('default.user'))
            self.assertEqual(table.id, str(test_tables['default.user'].uuid))
            self.assertEqual(table.get_database(), 'default')
            table_by_id = rest_api.get_table_by_id(table.id)
            self.assertEqual(table_by_id.get_database(), 'default')
            self.assertEqual(table_by_id.get_name(), 'user')

        finally:
            # Shutdown server
            server.shutdown()
            print("Server stopped")

    def test_ecs_loader_token(self):
        token = DLFToken(
            access_key_id='AccessKeyId',
            access_key_secret='AccessKeySecret',
            security_token='AQoDYXdzEJr...<remainder of security token>',
            expiration="2023-12-01T12:00:00Z"
        )
        token_json = JSON.to_json(token)
        role_name = 'test_role'
        config = ConfigResponse(defaults={"prefix": "mock-test"})
        server = RESTCatalogServer(
            data_path="/tmp/test_warehouse",
            auth_provider=None,
            config=config,
            warehouse="test_warehouse",
            role_name=role_name,
            token_json=token_json
        )
        try:
            # Start server
            server.start()
            ecs_metadata_url = f"http://localhost:{server.port}/ram/security-credential/"
            options = {
                CatalogOptions.DLF_TOKEN_LOADER.key(): 'ecs',
                CatalogOptions.DLF_TOKEN_ECS_METADATA_URL.key(): ecs_metadata_url
            }
            loader = DLFTokenLoaderFactory.create_token_loader(Options(options))
            load_token = loader.load_token()
            self.assertEqual(load_token.access_key_id, token.access_key_id)
            self.assertEqual(load_token.access_key_secret, token.access_key_secret)
            self.assertEqual(load_token.security_token, token.security_token)
            self.assertEqual(load_token.expiration, token.expiration)
            options_with_role = {
                CatalogOptions.DLF_TOKEN_LOADER.key(): 'ecs',
                CatalogOptions.DLF_TOKEN_ECS_METADATA_URL.key(): ecs_metadata_url,
                CatalogOptions.DLF_TOKEN_ECS_ROLE_NAME.key(): role_name,
            }
            loader = DLFTokenLoaderFactory.create_token_loader(Options(options_with_role))
            token = loader.load_token()
            self.assertEqual(load_token.access_key_id, token.access_key_id)
            self.assertEqual(load_token.access_key_secret, token.access_key_secret)
            self.assertEqual(load_token.security_token, token.security_token)
            self.assertEqual(load_token.expiration, token.expiration)
        finally:
            # Shutdown server
            server.shutdown()
            print("Server stopped")

    def test_reject_time_travel_options_before_sending_request(self):
        api = RESTApi.__new__(RESTApi)
        identifier = Identifier.create('db', 't')
        with self.assertRaisesRegex(ValueError, 'scan.version.*dynamic option'):
            api.create_table(identifier, Schema(options={'scan.version': '1'}))
        with self.assertRaisesRegex(ValueError, 'scan.tag-name.*dynamic option'):
            api.alter_table(identifier, [SchemaChange.set_option('scan.tag-name', 'v1')])
        with self.assertRaisesRegex(TypeError, 'SchemaChange'):
            api.alter_table(identifier, [{'action': 'setOption', 'key': 'scan.snapshot-id', 'value': '1'}])

    def test_rest_api_parameter_validation(self):
        rest_api = RESTApi.__new__(RESTApi)
        # Test __init__ with missing URI
        with self.assertRaises(ValueError) as context:
            RESTApi({"warehouse": "test"}, config_required=False)
        self.assertIn("URI cannot be empty", str(context.exception))

        # Test __init__ with empty URI
        with self.assertRaises(ValueError) as context:
            RESTApi({CatalogOptions.URI.key(): "   "}, config_required=False)
        self.assertIn("URI cannot be empty", str(context.exception))

        # Test create_database with empty name
        with self.assertRaises(ValueError) as context:
            rest_api.create_database("", {})
        self.assertIn("Database name cannot be empty", str(context.exception))

        # Test create_database with whitespace name
        with self.assertRaises(ValueError) as context:
            rest_api.create_database("   ", {})
        self.assertIn("Database name cannot be empty", str(context.exception))

        # Test get_database with empty name
        with self.assertRaises(ValueError) as context:
            rest_api.get_database("")
        self.assertIn("Database name cannot be empty", str(context.exception))

        # Test get_database with whitespace name
        with self.assertRaises(ValueError) as context:
            rest_api.get_database("   ")
        self.assertIn("Database name cannot be empty", str(context.exception))

        # Test get_table_by_id with empty id
        for table_id in ("", "   "):
            with self.assertRaises(ValueError) as context:
                rest_api.get_table_by_id(table_id)
            self.assertIn("Table id cannot be empty", str(context.exception))

        # Test drop_database with empty name
        with self.assertRaises(ValueError) as context:
            rest_api.drop_database("")
        self.assertIn("Database name cannot be empty", str(context.exception))

        # Test alter_database with empty name
        with self.assertRaises(ValueError) as context:
            rest_api.alter_database("", [], {})
        self.assertIn("Database name cannot be empty", str(context.exception))

        # Test list_tables with empty database_name
        with self.assertRaises(ValueError) as context:
            rest_api.list_tables("")
        self.assertIn("Database name cannot be empty", str(context.exception))

        # Test list_tables_paged with empty database_name
        with self.assertRaises(ValueError) as context:
            rest_api.list_tables_paged("")
        self.assertIn("Database name cannot be empty", str(context.exception))

        # Test create_table with None identifier
        with self.assertRaises(ValueError) as context:
            rest_api.create_table(None, Mock())
        self.assertIn("Identifier cannot be None", str(context.exception))

        # Test create_table with None schema
        with self.assertRaises(ValueError) as context:
            rest_api.create_table(Mock(), None)
        self.assertIn("Schema cannot be None", str(context.exception))

        # Test get_table with None identifier
        with self.assertRaises(ValueError) as context:
            rest_api.get_table(None)
        self.assertIn("Identifier cannot be None", str(context.exception))

        # Test drop_table with None identifier
        with self.assertRaises(ValueError) as context:
            rest_api.drop_table(None)
        self.assertIn("Identifier cannot be None", str(context.exception))

        # Test rename_table with None source_identifier
        with self.assertRaises(ValueError) as context:
            rest_api.rename_table(None, Mock())
        self.assertIn("Source identifier cannot be None", str(context.exception))

        # Test rename_table with None target_identifier
        with self.assertRaises(ValueError) as context:
            rest_api.rename_table(Mock(), None)
        self.assertIn("Target identifier cannot be None", str(context.exception))

        # Test load_table_token with None identifier
        with self.assertRaises(ValueError) as context:
            rest_api.load_table_token(None)
        self.assertIn("Identifier cannot be None", str(context.exception))

        # Test commit_snapshot with None identifier
        with self.assertRaises(ValueError) as context:
            rest_api.commit_snapshot(None, "uuid", None, Mock(), [])
        self.assertIn("Identifier cannot be None", str(context.exception))

        # Test commit_snapshot with None snapshot
        with self.assertRaises(ValueError) as context:
            rest_api.commit_snapshot(Mock(), "uuid", None, None, [])
        self.assertIn("Snapshot cannot be None", str(context.exception))

        # Test commit_snapshot with None statistics
        with self.assertRaises(ValueError) as context:
            rest_api.commit_snapshot(Mock(), "uuid", None, Mock(), None)
        self.assertIn("Statistics cannot be None", str(context.exception))

    def test_list_tables_paged_with_table_type_param(self):
        config = ConfigResponse(defaults={"prefix": "mock-test"})
        token = str(uuid.uuid4())
        server = RESTCatalogServer(
            data_path="/tmp/test_warehouse",
            auth_provider=BearTokenAuthProvider(token),
            config=config,
            warehouse="test_warehouse"
        )
        try:
            server.start()

            server.database_store.update({
                "default": server.mock_database("default", {"env": "test"})
            })

            data_fields = [
                DataField(0, "id", AtomicType("INT"), "id"),
            ]
            table_schema = TableSchema(
                TableSchema.CURRENT_VERSION,
                len(data_fields),
                data_fields,
                len(data_fields),
                [],
                [],
                {"type": "table"},
                "",
            )
            format_table_schema = TableSchema(
                TableSchema.CURRENT_VERSION,
                len(data_fields),
                data_fields,
                len(data_fields),
                [],
                [],
                {"type": "format-table"},
                "",
            )
            iceberg_table_schema = TableSchema(
                TableSchema.CURRENT_VERSION,
                len(data_fields),
                data_fields,
                len(data_fields),
                [],
                [],
                {"type": "iceberg-table"},
                "",
            )
            server.table_metadata_store.update({
                "default.normal_table_1": TableMetadata(
                    uuid=str(uuid.uuid4()),
                    is_external=True,
                    schema=table_schema
                ),
                "default.format_table_1": TableMetadata(
                    uuid=str(uuid.uuid4()),
                    is_external=True,
                    schema=format_table_schema
                ),
                "default.iceberg_table_1": TableMetadata(
                    uuid=str(uuid.uuid4()),
                    is_external=True,
                    schema=iceberg_table_schema
                ),
                "default.normal_table_2": TableMetadata(
                    uuid=str(uuid.uuid4()),
                    is_external=True,
                    schema=table_schema
                ),
                "default.format_table_2": TableMetadata(
                    uuid=str(uuid.uuid4()),
                    is_external=True,
                    schema=format_table_schema
                ),
                "default.iceberg_table_2": TableMetadata(
                    uuid=str(uuid.uuid4()),
                    is_external=True,
                    schema=iceberg_table_schema
                ),
            })

            options = {
                'uri': f"http://localhost:{server.port}",
                'warehouse': 'test_warehouse',
                'dlf.region': 'cn-hangzhou',
                "token.provider": "bear",
                'token': token
            }
            rest_api = RESTApi(options)

            all_result = rest_api.list_tables_paged("default")
            table_result = rest_api.list_tables_paged("default", table_type="table")
            format_table_result = rest_api.list_tables_paged("default", table_type="format-table")
            iceberg_table_result = rest_api.list_tables_paged("default", table_type="iceberg-table")

            self.assertEqual(
                [
                    "format_table_1",
                    "format_table_2",
                    "iceberg_table_1",
                    "iceberg_table_2",
                    "normal_table_1",
                    "normal_table_2",
                ],
                all_result.elements,
            )
            self.assertEqual(["normal_table_1", "normal_table_2"], table_result.elements)
            self.assertEqual(["format_table_1", "format_table_2"], format_table_result.elements)
            self.assertEqual(["iceberg_table_1", "iceberg_table_2"], iceberg_table_result.elements)

            filtered_with_pattern = rest_api.list_tables_paged(
                "default", table_type="table", table_name_pattern="%_2"
            )
            self.assertEqual(["normal_table_2"], filtered_with_pattern.elements)

            first_page = rest_api.list_tables_paged(
                "default", max_results=1, table_type="table"
            )
            self.assertEqual(["normal_table_1"], first_page.elements)
            self.assertIsNotNone(first_page.next_page_token)

            second_page = rest_api.list_tables_paged(
                "default", max_results=1, page_token=first_page.next_page_token, table_type="table"
            )
            self.assertEqual(["normal_table_2"], second_page.elements)
            self.assertEqual("normal_table_2", second_page.next_page_token)
        finally:
            server.shutdown()


class ConfigResponseTest(unittest.TestCase):

    def test_deserialize_overrides(self):
        response = JSON.from_json(
            '{"defaults": {"a": "1"}, "overrides": {"data-token.enabled": "true"}}',
            ConfigResponse,
        )
        self.assertEqual({"a": "1"}, response.defaults)
        self.assertEqual({"data-token.enabled": "true"}, response.overrides)

    def test_deserialize_without_overrides(self):
        response = JSON.from_json('{"defaults": {"a": "1"}}', ConfigResponse)
        self.assertIsNone(response.overrides)
        self.assertEqual({"a": "1"}, response.merge(Options({})).to_map())

    def test_serialize_skips_absent_overrides(self):
        self.assertEqual(
            '{"defaults": {"a": "1"}}',
            JSON.to_json(ConfigResponse(defaults={"a": "1"})),
        )

    def test_merge_priority(self):
        response = ConfigResponse(
            defaults={"only-default": "d", "shared": "from-defaults", "forced": "from-defaults"},
            overrides={"forced": "from-overrides", "only-override": "o"},
        )
        merged = response.merge(Options({"shared": "from-client", "forced": "from-client"}))
        self.assertEqual(
            {
                "only-default": "d",
                # client options win over server defaults
                "shared": "from-client",
                # server overrides win over client options
                "forced": "from-overrides",
                "only-override": "o",
            },
            merged.to_map(),
        )

    def test_merge_does_not_mutate_client_options(self):
        options = Options({"shared": "from-client"})
        response = ConfigResponse(defaults={"a": "1"}, overrides={"shared": "from-overrides"})
        response.merge(options)
        self.assertEqual({"shared": "from-client"}, options.to_map())

    def test_merge_filters_none_values(self):
        response = ConfigResponse(
            defaults={"from-defaults": None, "reset-by-override": "1"},
            overrides={"from-overrides": None, "reset-by-override": None},
        )
        merged = response.merge(Options({"from-client": None, "kept": "v"}))
        self.assertEqual({"kept": "v"}, merged.to_map())

    def test_merge_enables_data_token_from_overrides(self):
        response = ConfigResponse(
            defaults={},
            overrides={CatalogOptions.DATA_TOKEN_ENABLED.key(): "true"},
        )
        merged = response.merge(Options({CatalogOptions.DATA_TOKEN_ENABLED.key(): "false"}))
        self.assertTrue(merged.get(CatalogOptions.DATA_TOKEN_ENABLED))
