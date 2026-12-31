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

import json

import pyarrow as pa

from pypaimon.schema.arrow_schema import runtime_read_type
from pypaimon.schema.data_types import DataField, DataTypeParser, RowType


def data_fields(fields):
    return [DataField(f.id(), f.name(), DataTypeParser.parse_data_type(f.data_type()),
                      f.description(), f.default_value()) for f in fields]


def read_type_json(fields):
    """Reads and shard updates must request the same nullable nested fields."""
    return json.dumps(runtime_read_type(RowType(True, fields)).to_dict())


def arrow_schema(fields, *, runtime=False):
    """Use Core's Arrow layout for the declared fields or the nullable read view."""
    from pypaimon_rust.data import read_arrow_schema
    if runtime:
        fields = runtime_read_type(RowType(True, fields)).fields
    else:
        # Both the Rust conversion and the declared metadata need the same fields.
        fields = tuple(fields)
    schema = read_arrow_schema(json.dumps([field.to_dict() for field in fields]))
    if runtime:
        return schema
    # Declared fields expose column comments. Keep Parquet field IDs on runtime batches.
    return pa.schema([
        column.with_metadata({b'description': field.description.encode('utf-8')})
        if field.description else column.remove_metadata()
        for column, field in zip(schema, fields)
    ])
