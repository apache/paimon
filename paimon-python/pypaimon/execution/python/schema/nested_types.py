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

"""Inspect nested logical types for Python file format validation and conversion."""

from pypaimon.schema.data_types import ArrayType, AtomicType, MapType, MultisetType, RowType, VectorType
from pypaimon.schema.variant_read_type import VARIANT_METADATA_PREFIX


def contains_type(data_type, matches):
    if matches(data_type):
        return True
    if isinstance(data_type, RowType):
        return any(contains_type(field.type, matches) for field in data_type.fields)
    if isinstance(data_type, (ArrayType, VectorType, MultisetType)):
        return contains_type(data_type.element, matches)
    if isinstance(data_type, MapType):
        return contains_type(data_type.key, matches) or contains_type(data_type.value, matches)
    return False


def is_variant(data_type):
    return isinstance(data_type, AtomicType) and data_type.type.upper() == 'VARIANT'


def has_variant_extractions(fields):
    """Python file readers cannot evaluate typed VARIANT paths in a projected ROW."""
    for field in fields:
        if isinstance(field.type, RowType):
            children = field.type.fields
            if children and all((child.description or '').startswith(VARIANT_METADATA_PREFIX) for child in children):
                return True
            if has_variant_extractions(children):
                return True
    return False
