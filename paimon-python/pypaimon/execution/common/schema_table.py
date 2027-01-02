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


"""Metadata shared by file-store tables. Simple and system tables have their own keys."""

from pypaimon.table.table import Table, TableOptions


class SchemaTable(Table):
    def _init_from_schema(self, file_io, identifier, table_path, schema):
        self.file_io = file_io
        self.identifier = identifier
        self.table_path = table_path
        self._set_schema(schema)

    def _set_schema(self, schema):
        self.field_names = schema.field_names
        self.primary_keys = schema.primary_keys
        self.partition_keys = schema.partition_keys
        self.trimmed_primary_keys = schema.trimmed_primary_keys
        self.options = TableOptions(schema.options)
        self.cross_partition_update = schema.cross_partition_update()
        self.is_primary_key_table = bool(self.primary_keys)

    @property
    def fields(self):
        return self.schema().fields

    @property
    def field_dict(self):
        return {field.name: field for field in self.fields}

    @property
    def primary_keys_fields(self):
        if not self.primary_keys:
            return []
        fields = self.field_dict
        return [fields[name] for name in self.primary_keys]

    @property
    def partition_keys_fields(self):
        if not self.partition_keys:
            return []
        fields = self.field_dict
        return [fields[name] for name in self.partition_keys]

    @property
    def trimmed_primary_keys_fields(self):
        if not self.trimmed_primary_keys:
            return []
        fields = self.field_dict
        return [fields[name] for name in self.trimmed_primary_keys]
