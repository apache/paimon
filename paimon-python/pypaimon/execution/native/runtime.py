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

"""Lazy discovery and process safety for the optional Native runtime."""

from importlib import import_module


def unsupported_native(operation):
    """Explain how to select Python without changing the current table's backend."""
    raise NotImplementedError(
        "Unsupported Rust operation ({}). Set native.enabled=false when creating the catalog "
        "or opening the table with Table.from_path().".format(operation))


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


def require_native_runtime():
    if not native_runtime_available():
        unsupported_native('pypaimon-rust is unavailable')


def native_runtime_available() -> bool:
    """Whether the optional companion Rust extension is installed.

    Native paths require this release's APIs.
    """
    try:
        import_module('pypaimon_rust.datafusion')
    except ImportError:
        return False
    return True
