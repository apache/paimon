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

"""Use the Rust table directly and resolve manually supplied views when needed."""

from pypaimon.execution.native.catalog.rust_catalog import _options_to_native, native_filesystem_path, schema_json
from pypaimon.table.table_factory import is_rust_table


def _resolved_schema_json(table):
    return schema_json(table.table_schema)


def _native_table(table):
    if not is_rust_table(table):
        raise TypeError("Native execution requires a RustTable")
    native = table._native
    if native is None:
        return _from_schema(table)
    if table._native_schema != (table.table_schema, table.table_schema.options):
        return native.copy_with_resolved_schema(_resolved_schema_json(table))
    return native


def _from_schema(table):
    """Only manually constructed tables lack a Rust handle."""
    loader = table.catalog_loader
    branch = table.current_branch()
    if loader is None:
        from pypaimon_rust.datafusion import Table
        return Table.from_resolved_schema(
            table.table_path, _resolved_schema_json(table), branch=branch,
            options=_options_to_native(table.file_io.properties.to_map()))
    name = table.identifier
    path = native_filesystem_path(table.table_path) if loader.metastore == 'filesystem' else table.table_path
    return loader.native_catalog().table_from_resolved_schema(
        (name.get_database_name(), name.get_object_name()), path, _resolved_schema_json(table), branch=branch)
