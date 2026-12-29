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

PRESERVE_DELETE_BOUNDARY_KEY = "partial-update.preserve-delete-boundary"


def _preserve_delete_boundary_enabled(options: dict) -> bool:
    # Same as Java Boolean.parseBoolean, unset means false.
    return str(options.get(PRESERVE_DELETE_BOUNDARY_KEY)).lower() == "true"


def check_preserve_delete_boundary_override(schema_options: dict, options: dict) -> None:
    """Reject changing ``partial-update.preserve-delete-boundary`` through dynamic options.

    The option decides how a stored ``UPDATE_AFTER`` is read, so every reader and writer must use
    the value of the table schema. Mirrors the Java immutable option check for dynamic options.
    """
    if PRESERVE_DELETE_BOUNDARY_KEY in options and _preserve_delete_boundary_enabled(
            options) != _preserve_delete_boundary_enabled(schema_options):
        raise ValueError(f"Option '{PRESERVE_DELETE_BOUNDARY_KEY}' cannot be changed by dynamic options.")


def check_preserve_delete_boundary_unsupported(table) -> None:
    """Reject reading and writing tables with ``partial-update.preserve-delete-boundary``.

    Their data files store an internal ``UPDATE_AFTER`` reset marker, and a user written
    ``UPDATE_AFTER`` must be stored as ``INSERT``. Neither the Python nor the native backend
    implements this encoding, so reading or writing such a table would silently produce results
    that differ from Java. Reads are checked by the shared ``TableRead``, and writes by
    the writer of each backend.
    """
    if table.is_primary_key_table and _preserve_delete_boundary_enabled(table.options.to_map()):
        raise NotImplementedError(
            "'{}' is not supported by pypaimon yet: the data files of this table store an "
            "internal reset marker that pypaimon cannot read or write. Use a Java based "
            "engine such as Flink or Spark to access this table.".format(PRESERVE_DELETE_BOUNDARY_KEY))
