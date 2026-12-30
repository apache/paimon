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

"""REST representations of permissions and data policies."""

from pypaimon.management.column_mask import ColumnMask
from pypaimon.management.permission_columns import PermissionColumns
from pypaimon.management.permission_resource import PermissionResource
from pypaimon.management.row_filter import RowFilter


def permission_resource_to_dict(value):
    result = {value.FIELD_TYPE: value.get_type().name}
    for name, field in ((value.FIELD_DATABASE, value.get_database()),
                        (value.FIELD_TABLE, value.get_table()),
                        (value.FIELD_FUNCTION, value.get_function()),
                        (value.FIELD_VIEW, value.get_view())):
        if field is not None:
            result[name] = field
    return result


def permission_resource_from_dict(cls, data):
    return cls(data.get(cls.FIELD_TYPE), data.get(cls.FIELD_DATABASE),
               data.get(cls.FIELD_TABLE), data.get(cls.FIELD_FUNCTION),
               data.get(cls.FIELD_VIEW))


def permission_assignment_to_dict(value):
    resource = value.get_resource()
    columns = value.get_columns()
    result = {
        value.FIELD_RESOURCE: None if resource is None else permission_resource_to_dict(resource),
        value.FIELD_ACCESS: value.get_access(),
        value.FIELD_PRINCIPAL: value.get_principal(),
    }
    if columns is not None:
        names = columns.get_column_names()
        if names is not None:
            result[value.FIELD_COLUMNS] = {columns.FIELD_COLUMN_NAMES: list(names)}
        else:
            result[value.FIELD_COLUMNS] = {
                columns.FIELD_EXCLUDED_COLUMN_NAMES: list(columns.get_excluded_column_names())}
    if value.get_expire_time() is not None:
        result[value.FIELD_EXPIRE_TIME] = value.get_expire_time()
    return result


def assignment_fields(cls, data):
    resource = data.get(cls.FIELD_RESOURCE)
    if resource is not None:
        resource = permission_resource_from_dict(PermissionResource, resource)
    columns = data.get(cls.FIELD_COLUMNS)
    if columns is not None:
        if not isinstance(columns, dict):
            raise TypeError("columns must be a JSON object.")
        for key in (PermissionColumns.FIELD_COLUMN_NAMES, PermissionColumns.FIELD_EXCLUDED_COLUMN_NAMES):
            if columns.get(key) is not None and not isinstance(columns[key], list):
                raise TypeError("{} must be a JSON array.".format(key))
        columns = PermissionColumns(columns.get(PermissionColumns.FIELD_COLUMN_NAMES),
                                    columns.get(PermissionColumns.FIELD_EXCLUDED_COLUMN_NAMES))
    return (resource, data.get(cls.FIELD_ACCESS), data.get(cls.FIELD_PRINCIPAL),
            columns, data.get(cls.FIELD_EXPIRE_TIME))


def permission_assignment_from_dict(cls, data):
    return cls._from_response_fields(*assignment_fields(cls, data))


def policy_fields_to_dict(value):
    result = {}
    row_filter = value.get_row_filter()
    column_mask = value.get_column_mask()
    if row_filter is not None:
        result[value.FIELD_ROW_FILTER] = {row_filter.FIELD_PREDICATE: row_filter.get_predicate()}
    if column_mask is not None:
        result[value.FIELD_COLUMN_MASK] = {
            column_mask.FIELD_ON_COLUMN: column_mask.get_on_column(),
            column_mask.FIELD_TRANSFORM: column_mask.get_transform(),
        }
    result[value.FIELD_PRINCIPAL] = value.get_principal()
    return result


def policy_fields_from_dict(cls, data):
    row_filter = data.get(cls.FIELD_ROW_FILTER)
    column_mask = data.get(cls.FIELD_COLUMN_MASK)
    if row_filter is not None:
        row_filter = RowFilter(row_filter.get(RowFilter.FIELD_PREDICATE))
    if column_mask is not None:
        column_mask = ColumnMask(column_mask.get(ColumnMask.FIELD_ON_COLUMN),
                                 column_mask.get(ColumnMask.FIELD_TRANSFORM))
    return row_filter, column_mask, data.get(cls.FIELD_PRINCIPAL)


def data_policy_to_dict(value):
    return {value.FIELD_RESOURCE: permission_resource_to_dict(value.get_resource()), **policy_fields_to_dict(value)}


def data_policy_from_dict(cls, data):
    resource = data.get(cls.FIELD_RESOURCE)
    return cls(None if resource is None else permission_resource_from_dict(PermissionResource, resource),
               *policy_fields_from_dict(cls, data))
