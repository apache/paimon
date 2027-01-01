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

"""Conversions between PyPaimon catalog objects and their native counterparts."""

from typing import TYPE_CHECKING, Union

from pypaimon.catalog.metadata import SemanticView, SemanticViewDefinition
from pypaimon.catalog.model import Model, ModelField, ProviderModelDefinition
from pypaimon.common.identifier import Identifier
from pypaimon.function import function_change as changes
from pypaimon.function.function import Function, FunctionImpl
from pypaimon.function.function_definition import (
    FileFunctionDefinition, FunctionDefinition, FunctionFileResource, LambdaFunctionDefinition, SQLFunctionDefinition,
)
from pypaimon.management.column_mask import ColumnMask
from pypaimon.management.data_policy import DataPolicy
from pypaimon.management.list_permissions_request import ListPermissionsRequest
from pypaimon.management.list_policies_request import ListPoliciesRequest
from pypaimon.management.permission_assignment import PermissionAssignment
from pypaimon.management.permission_columns import PermissionColumns
from pypaimon.management.permission_resource import PermissionResource
from pypaimon.management.policy_type import PolicyType
from pypaimon.management.row_filter import RowFilter
from pypaimon.execution.native.schema import data_fields

if TYPE_CHECKING:
    import pypaimon_rust as rust


def identifier(value: 'rust.Identifier') -> Identifier:
    return Identifier.create(value.database, value.object_name)


def native_identifier(value: Union[Identifier, str]) -> 'rust.Identifier':
    import pypaimon_rust as rust

    if isinstance(value, str):
        value = Identifier.from_string(value)
    return rust.Identifier(value.get_database_name(), value.get_object_name())


def _native_definition(value: FunctionDefinition) -> 'rust.FunctionDefinition':
    import pypaimon_rust as rust

    if isinstance(value, SQLFunctionDefinition):
        return rust.FunctionDefinition.Sql(value.definition)
    if isinstance(value, LambdaFunctionDefinition):
        return rust.FunctionDefinition.Lambda(value.definition, value.language)
    if isinstance(value, FileFunctionDefinition):
        files = [rust.FunctionFileResource(f.resource_type, f.uri) for f in value.file_resources or ()]
        return rust.FunctionDefinition.File(files, value.language, value.class_name, value.function_name)
    raise TypeError(f"Unsupported function definition {type(value).__name__}")


def _definition(value: 'rust.FunctionDefinition') -> FunctionDefinition:
    import pypaimon_rust as rust

    if isinstance(value, rust.FunctionDefinition.Sql):
        return FunctionDefinition.sql(value.definition)
    if isinstance(value, rust.FunctionDefinition.Lambda):
        return FunctionDefinition.lambda_def(value.definition, value.language)
    files = [FunctionFileResource(f.resource_type, f.uri) for f in value.file_resources]
    return FunctionDefinition.file(files, value.language, value.class_name, value.function_name)


def native_function(database: str, value: Function) -> 'rust.Function':
    import pypaimon_rust as rust

    def fields(params):
        return None if params is None else [
            rust.DataField(f.id, f.name, f.type.to_dict(), f.description, f.default_value) for f in params]

    return rust.Function(
        rust.Identifier(database, value.name()), fields(value.input_params()), fields(value.return_params()),
        value.is_deterministic(), {k: _native_definition(v) for k, v in value.definitions().items()},
        value.comment(), value.options())


def function(value: 'rust.Function') -> FunctionImpl:
    def fields(params):
        return None if params is None else data_fields(params)

    return FunctionImpl(
        identifier(value.identifier), fields(value.input_params), fields(value.return_params),
        value.deterministic, {k: _definition(v) for k, v in value.definitions.items()}, value.comment, value.options)


def native_change(change: changes.FunctionChange) -> 'rust.FunctionChange':
    import pypaimon_rust as rust

    if isinstance(change, changes.SetFunctionOption):
        return rust.FunctionChange.set_option(change.key, change.value)
    if isinstance(change, changes.RemoveFunctionOption):
        return rust.FunctionChange.remove_option(change.key)
    if isinstance(change, changes.UpdateFunctionComment):
        return rust.FunctionChange.update_comment(change.comment)
    if isinstance(change, changes.AddDefinition):
        return rust.FunctionChange.add_definition(change.name, _native_definition(change.definition))
    if isinstance(change, changes.UpdateDefinition):
        return rust.FunctionChange.update_definition(change.name, _native_definition(change.definition))
    if isinstance(change, changes.DropDefinition):
        return rust.FunctionChange.drop_definition(change.name)
    raise TypeError(f"Unsupported function change {type(change).__name__}")


def _provider(value, definition_type, field_type):
    def fields(values):
        return None if values is None else [field_type(f.name, f.data_type, f.modality) for f in values]

    return definition_type(value.provider, value.provider_model, fields(value.inputs), fields(value.outputs),
                           value.options)


def native_model(value: Model) -> 'rust.Model':
    import pypaimon_rust as rust

    definition = _provider(value.definition, rust.ProviderModelDefinition, rust.ModelField)
    return rust.Model(native_identifier(value.identifier), definition, value.comment)


def model(value: 'rust.Model') -> Model:
    definition = _provider(value.definition, ProviderModelDefinition, ModelField)
    return Model(identifier(value.identifier), definition, value.comment)


def semantic_view(value: 'rust.SemanticView') -> SemanticView:
    definition = value.definition
    return SemanticView(value.name, SemanticViewDefinition(definition.format, definition.content))


def native_resource(value: Union[PermissionResource, 'rust.PermissionResource']) -> 'rust.PermissionResource':
    import pypaimon_rust as rust

    if isinstance(value, rust.PermissionResource):
        return value
    kind = rust.ResourceType(value.get_type().name)
    return rust.PermissionResource(
        kind, value.get_database(), value.get_table(), value.get_function(), value.get_view())


def _resource(value: 'rust.PermissionResource') -> PermissionResource:
    return PermissionResource(value.resource_type.name, value.database, value.table, value.function, value.view)


def native_permission_request(request: ListPermissionsRequest) -> 'rust.ListPermissionsRequest':
    import pypaimon_rust as rust

    if not isinstance(request, ListPermissionsRequest):
        raise TypeError("Expected a PyPaimon ListPermissionsRequest.")
    return rust.ListPermissionsRequest(
        native_resource(request._resource), request.get_principal(), request._access,
        request.get_max_results(), request.get_page_token())


def native_assignment(value: Union[PermissionAssignment, 'rust.PermissionAssignment']) -> 'rust.PermissionAssignment':
    import pypaimon_rust as rust

    if isinstance(value, rust.PermissionAssignment):
        return value
    columns = value.get_columns()
    if columns is not None:
        names = columns.get_column_names()
        columns = (rust.PermissionColumns.names(names) if names is not None
                   else rust.PermissionColumns.excluded(columns.get_excluded_column_names()))
    return rust.PermissionAssignment(native_resource(value.get_resource()), value.get_access(), value.get_principal(),
                                     columns, value.get_expire_time())


def assignment(value: 'rust.PermissionAssignment') -> PermissionAssignment:
    columns = value.columns
    if columns is not None:
        columns = PermissionColumns(columns.column_names, columns.excluded_column_names)
    return PermissionAssignment._from_response_fields(
        _resource(value.resource), value.access, value.principal, columns, value.expire_time)


def native_policy_type(value: Union[PolicyType, 'rust.PolicyType']) -> 'rust.PolicyType':
    import pypaimon_rust as rust

    return value if isinstance(value, rust.PolicyType) else rust.PolicyType(value.name)


def native_policy_request(request: ListPoliciesRequest) -> 'rust.ListPoliciesRequest':
    import pypaimon_rust as rust

    if not isinstance(request, ListPoliciesRequest):
        raise TypeError("Expected a PyPaimon ListPoliciesRequest.")
    kind = request.get_type()
    return rust.ListPoliciesRequest(
        native_resource(request.get_resource()), native_policy_type(kind) if kind is not None else None,
        request.get_principal(), request.get_column(), request.get_max_results(), request.get_page_token())


def native_policy(value: Union[DataPolicy, 'rust.DataPolicy']) -> 'rust.DataPolicy':
    import pypaimon_rust as rust

    if isinstance(value, rust.DataPolicy):
        return value
    row = value.get_row_filter()
    mask = value.get_column_mask()
    return rust.DataPolicy(native_resource(value.get_resource()), value.get_principal(),
                           row_filter=rust.RowFilter(row.get_predicate()) if row else None,
                           column_mask=rust.ColumnMask(mask.get_on_column(), mask.get_transform()) if mask else None)


def policy(value: 'rust.DataPolicy') -> DataPolicy:
    row, mask = value.row_filter, value.column_mask
    return DataPolicy(_resource(value.resource), RowFilter(row.predicate) if row else None,
                      ColumnMask(mask.on_column, mask.transform) if mask else None, value.principal)
