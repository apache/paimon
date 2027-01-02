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

"""Open the same metadata with each implementation for interoperability tests."""

from pypaimon.branch.branch_manager import BranchManager


def schema_file_path(table, schema_id):
    """Locate a schema fixture independently of the table's execution backend."""
    root = BranchManager.branch_path(table.table_path, table.current_branch())
    return f"{root}/schema/schema-{schema_id}"


def python_schema(table):
    from pypaimon.schema.table_schema import TableSchema

    schema = table.table_schema
    return schema if isinstance(schema, TableSchema) else TableSchema.from_json(schema.to_json())


def python_table(table):
    from pypaimon.common.file_io import FileIO
    from pypaimon.execution.native.rust_table import RustTable
    from pypaimon.execution.python.file_store_table import FileStoreTable

    file_io = FileIO.get(table.table_path, table.file_io.properties)
    if isinstance(table, RustTable):
        from pypaimon.execution.python.catalog.catalog_environment import CatalogEnvironment
        loader = table.catalog_loader
        rest = loader is not None and loader.native_catalog().supports_version_management()
        if rest:
            from pypaimon.execution.python.rest.rest_catalog_loader import RESTCatalogLoader
            loader = RESTCatalogLoader(table.catalog_context())
        environment = CatalogEnvironment(
            table.identifier, table.uuid() if rest else None,
            None if rest and table._native.is_external() else loader,
            supports_version_management=rest, catalog_context=table.catalog_context())
    else:
        environment = table.catalog_environment
    return FileStoreTable(file_io, table.identifier, table.table_path, python_schema(table), environment)


def rust_table(table):
    from pypaimon_rust import Table
    from pypaimon.execution.native.catalog.rust_catalog import _options_to_native, schema_json
    from pypaimon.execution.native.rust_table import RustTable
    if isinstance(table, RustTable):
        return table
    native = Table.from_resolved_schema(
        table.table_path, schema_json(table.table_schema), branch=table.current_branch(),
        options=_options_to_native(table.file_io.properties.to_map()))
    return RustTable(table.file_io, table.identifier, native)


def partition_rows(table):
    from pypaimon.table.system.system_table_loader import load
    builder = load('partitions', table).new_read_builder()
    return builder.new_read().to_arrow(builder.new_scan().plan()).to_pylist()
