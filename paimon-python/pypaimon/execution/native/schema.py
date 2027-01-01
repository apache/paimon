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

"""Translate logical fields for Rust readers and writers."""

from pypaimon.schema.data_types import DataField, DataTypeParser
from pypaimon.schema.table_schema import TableSchema


def data_fields(fields):
    return [DataField(f.id, f.name, DataTypeParser.parse_data_type(f.data_type()),
                      f.description, f.default_value) for f in fields]


def public_schema(schema):
    if isinstance(schema, TableSchema):
        return schema
    return TableSchema(version=schema.version, id=schema.id, fields=data_fields(schema.fields),
                       highest_field_id=schema.highest_field_id, partition_keys=schema.partition_keys,
                       primary_keys=schema.primary_keys, options=schema.options, comment=schema.comment,
                       time_millis=schema.time_millis)


def arrow_schema(fields, *, runtime=False):
    """Use Core's Arrow layout for the declared fields or the nullable read view."""
    from pypaimon_rust.data import read_arrow_schema, to_arrow_schema
    convert = read_arrow_schema if runtime else to_arrow_schema
    return convert(fields)
