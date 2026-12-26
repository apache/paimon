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


def unsupported_native(operation):
    """Explain how to select Python without changing the current table's backend."""
    raise NotImplementedError(
        "Unsupported Rust operation ({}). Set native.enabled=false when creating the catalog "
        "or opening the table with Table.from_path().".format(operation))


def require_native(result, operation):
    """Only None denotes an unsupported capability. Empty results are valid."""
    if result is None:
        unsupported_native(operation)
    return result


def is_native_catalog_error(error, code, *resources):
    """Match a specific SDK failure without importing Rust on the Python path."""
    import sys
    runtime = sys.modules.get('pypaimon_rust')
    return (runtime is not None and isinstance(error, runtime.CatalogError)
            and error.code == code and error.resource_type in resources)


def propagate_fork_safety_error(error):
    """Recognize an already-loaded SDK error without loading another backend."""
    import sys
    runtime = sys.modules.get('pypaimon_rust')
    error_type = getattr(runtime, 'ForkSafetyError', None)
    if error_type is None:
        return
    current, seen = error, set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, error_type):
            raise current
        current = current.__cause__ or current.__context__


def try_prepare_native(factory, *args, **kwargs):
    """Factories may decline an unsupported operation. Never retry an error in Python."""
    try:
        return factory(*args, **kwargs)
    except Exception as error:
        propagate_fork_safety_error(error)
        raise


def prepare_native(operation, factory, *args, **kwargs):
    return require_native(try_prepare_native(factory, *args, **kwargs), operation)
