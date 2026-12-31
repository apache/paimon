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

from pypaimon.execution.python.schema.data_file import data_file_fields
from pypaimon.schema.data_types import RowType, collect_field_ids
from pypaimon.table.special_fields import SpecialFields


def resolve_write_fields(schema, write_cols):
    """Resolve file write paths in their historical schema, matching Java ROW paths."""
    if write_cols is None:
        fields = data_file_fields(schema) if hasattr(schema, 'options') else schema.fields
        return [field for field in fields if not SpecialFields.is_system_field(field.name)]
    top_fields = {field.name: field for field in schema.fields}
    result = []
    for name in write_cols:
        if SpecialFields.is_system_field(name):
            continue
        # Exact names containing dots take precedence at every ROW level.
        fields, path = top_fields, name
        while True:
            field = fields.get(path)
            if field is not None:
                break
            head, separator, path = path.partition('.')
            parent = fields.get(head)
            if not separator or parent is None or not isinstance(parent.type, RowType):
                break
            fields = {child.name: child for child in parent.type.fields}
        if field is None:
            raise RuntimeError("Column '{}' not found in schema {}".format(name, schema.id))
        result.append(field)
    return result


def validate_row_id_update_fields(current_schema, load_schema, files):
    """Reject staged updates whose written field IDs are absent from this schema."""
    current_ids = set()
    for field in current_schema.fields:
        current_ids.add(field.id)
        collect_field_ids(field.type, current_ids)
    checked = set()
    for file in files:
        if file.first_row_id is None:
            continue
        key = (file.schema_id, None if file.write_cols is None else tuple(file.write_cols))
        if key in checked:
            continue
        schema = current_schema if file.schema_id == current_schema.id else load_schema(file.schema_id)
        if schema is None:
            raise RuntimeError('Schema {} not found'.format(file.schema_id))
        written_ids = set()
        for field in resolve_write_fields(schema, file.write_cols):
            written_ids.add(field.id)
            collect_field_ids(field.type, written_ids)
        if not written_ids.issubset(current_ids):
            raise RuntimeError('Row-id update cannot restore a dropped field')
        checked.add(key)
