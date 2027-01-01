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
    fields = {"type": value.get_type().name, "database": value.get_database(), "table": value.get_table(),
              "function": value.get_function(), "view": value.get_view()}
    return {key: field for key, field in fields.items() if field is not None}


def permission_resource_from_dict(cls, data):
    return cls(data.get("type"), data.get("database"), data.get("table"), data.get("function"), data.get("view"))


def permission_assignment_to_dict(value):
    resource = value.get_resource()
    columns = value.get_columns()
    result = {
        "resource": None if resource is None else permission_resource_to_dict(resource),
        "access": value.get_access(),
        "principal": value.get_principal(),
    }
    if columns is not None:
        names = columns.get_column_names()
        if names is not None:
            result["columns"] = {"columnNames": list(names)}
        else:
            result["columns"] = {"excludedColumnNames": list(columns.get_excluded_column_names())}
    if value.get_expire_time() is not None:
        result["expireTime"] = value.get_expire_time()
    return result


def assignment_fields(data):
    resource = data.get("resource")
    if resource is not None:
        resource = permission_resource_from_dict(PermissionResource, resource)
    columns = data.get("columns")
    if columns is not None:
        if not isinstance(columns, dict):
            raise TypeError("columns must be a JSON object.")
        for key in ("columnNames", "excludedColumnNames"):
            if columns.get(key) is not None and not isinstance(columns[key], list):
                raise TypeError("{} must be a JSON array.".format(key))
        columns = PermissionColumns(columns.get("columnNames"), columns.get("excludedColumnNames"))
    return (resource, data.get("access"), data.get("principal"),
            columns, data.get("expireTime"))


def permission_assignment_from_dict(cls, data):
    return cls._from_response_fields(*assignment_fields(data))


def policy_fields_to_dict(value):
    result = {}
    row_filter = value.get_row_filter()
    column_mask = value.get_column_mask()
    if row_filter is not None:
        result["rowFilter"] = {"predicate": row_filter.get_predicate()}
    if column_mask is not None:
        result["columnMask"] = {
            "onColumn": column_mask.get_on_column(),
            "transform": column_mask.get_transform(),
        }
    result["principal"] = value.get_principal()
    return result


def policy_fields_from_dict(data):
    row_filter = data.get("rowFilter")
    column_mask = data.get("columnMask")
    if row_filter is not None:
        row_filter = RowFilter(row_filter.get("predicate"))
    if column_mask is not None:
        column_mask = ColumnMask(column_mask.get("onColumn"), column_mask.get("transform"))
    return row_filter, column_mask, data.get("principal")


def data_policy_to_dict(value):
    return {"resource": permission_resource_to_dict(value.get_resource()), **policy_fields_to_dict(value)}


def data_policy_from_dict(cls, data):
    resource = data.get("resource")
    return cls(None if resource is None else permission_resource_from_dict(PermissionResource, resource),
               *policy_fields_from_dict(data))
