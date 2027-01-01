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

from pypaimon.schema.arrow_schema import runtime_read_type
from pypaimon.schema.data_types import DataField, DataTypeParser, RowType
from pypaimon.schema.table_schema import TableSchema


def data_fields(fields):
    return [DataField(f.id, f.name, DataTypeParser.parse_data_type(f.data_type()),
                      f.description, f.default_value) for f in fields]


def public_schema(schema):
    """Materialize the documented Python values only at a metadata boundary."""
    if schema is None or isinstance(schema, TableSchema):
        return schema
    return TableSchema(version=schema.version, id=schema.id, fields=data_fields(schema.fields),
                       highest_field_id=schema.highest_field_id, partition_keys=schema.partition_keys,
                       primary_keys=schema.primary_keys, options=schema.options, comment=schema.comment,
                       time_millis=schema.time_millis)


def read_fields(fields):
    """Read projections and shard updates use the same nullable nested fields."""
    return [field.to_dict() for field in runtime_read_type(RowType(True, fields)).fields]


def arrow_schema(fields, *, runtime=False):
    """Use Core's Arrow layout for the declared fields or the nullable read view."""
    from pypaimon_rust.data import read_arrow_schema, to_arrow_schema
    if runtime:
        return read_arrow_schema(read_fields(fields))
    return to_arrow_schema(field.to_dict() for field in fields)
