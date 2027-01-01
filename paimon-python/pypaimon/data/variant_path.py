# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Standalone Arrow helpers use the default execution mode without creating a catalog."""


def _execution():
    from pypaimon.common.options.config import CatalogOptions
    if CatalogOptions.NATIVE_ENABLED.default_value():
        from pypaimon.execution.native import variant_path
    else:
        from pypaimon.execution.python import variant_path
    return variant_path


def variant_get(column, path, data_type=None):
    """Read one exact path or a mapping of paths to Arrow types."""
    return _execution().variant_get(column, path, data_type)


def variant_replace(column, path, replacement=None, strict=False):
    """Replace existing VARIANT paths. With strict=True, reject missing paths."""
    return _execution().variant_replace(column, path, replacement, strict)


def variant_set(column, path, value=None):
    """Replace existing VARIANT paths or insert missing final object keys."""
    return _execution().variant_set(column, path, value)


def variant_to_pylist(column, fields):
    """Decode literal object fields, omitting absent fields and preserving nulls."""
    return _execution().variant_to_pylist(column, fields)
