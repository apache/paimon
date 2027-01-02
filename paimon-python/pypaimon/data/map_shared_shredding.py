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
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Selected MAP keys in a logical projection."""

from copy import copy
from typing import List

_SELECTED_KEYS_PREFIX = "__PAIMON_MAP_SELECTED_KEYS:"
_SELECTED_KEYS_DELIMITER = ";"


def map_selected_keys(description: str) -> List[str]:
    if not description or not description.startswith(_SELECTED_KEYS_PREFIX):
        raise ValueError("Invalid selected-key MAP metadata: {}".format(
            description))
    return description[len(_SELECTED_KEYS_PREFIX):].split(
        _SELECTED_KEYS_DELIMITER)


def is_map_selected_keys_field(field) -> bool:
    from pypaimon.schema.data_types import RowType

    return (
        isinstance(field.type, RowType)
        and field.description is not None
        and field.description.startswith(_SELECTED_KEYS_PREFIX)
    )


def map_selected_keys_field(field, keys, value_type=None):
    """Build the temporary ROW used by selected-key MAP reads."""
    from pypaimon.schema.data_types import DataField, MapType, RowType, field_data_type

    if not keys:
        raise ValueError("Selected MAP keys must not be empty")
    if len(set(keys)) != len(keys):
        raise ValueError("Selected MAP keys must not contain duplicates")
    for key in keys:
        if not isinstance(key, str):
            raise TypeError("Selected MAP keys must be strings")
        if _SELECTED_KEYS_DELIMITER in key:
            raise ValueError(
                "Selected MAP key must not contain '{}': {}".format(
                    _SELECTED_KEYS_DELIMITER, key))
        if key.startswith(_SELECTED_KEYS_PREFIX):
            raise ValueError(
                "Selected MAP key must not start with metadata prefix: {}".format(
                    key))

    if value_type is None:
        data_type = field_data_type(field)
        if not isinstance(data_type, MapType):
            raise TypeError("Selected-key projection requires a MAP field")
        value_type = data_type.value
    children = []
    for index, key in enumerate(keys):
        child_type = copy(value_type)
        child_type.nullable = True
        children.append(DataField(index, key, child_type))
    return DataField(
        field.id,
        field.name,
        RowType(field.is_nullable(), children),
        _SELECTED_KEYS_PREFIX + _SELECTED_KEYS_DELIMITER.join(keys),
    )
