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

"""Global-index builds delegated to Rust, retaining Python's commit API."""

from pypaimon.execution.native.read.builder import _predicate_to_native
from pypaimon.execution.native.table import _native_table, _options_to_native


def _builder(builder, partition_filter):
    """Rust owns validation, snapshot selection, shard planning and file generation."""
    table = builder._table
    # Keep build parameters separate from schema defaults: alias precedence is
    # resolved within each source, then explicit build parameters win.
    options = _options_to_native(builder._user_options)
    table_overrides = {key: None for key, value in builder._user_options.items() if value is None}
    native_table = table.copy_without_time_travel(table_overrides) if table_overrides else table
    native = _native_table(native_table).new_global_index_build_builder()
    native.with_index_columns(builder._index_columns).with_index_type(builder._index_type)
    native.with_options(options)
    if partition_filter is not None:
        native.with_partition_filter(_predicate_to_native(partition_filter))
    return native


def execute_native_global_index(builder, partition_filter):
    return _builder(builder, partition_filter).execute()


def build_native_global_index(builder, partition_filter, *, execution="local", concurrency=None, ray_remote_args=None):
    native = _builder(builder, partition_filter)
    if execution == "ray":
        from pypaimon.ray.global_index_build import build_native_index
        # Planning may authorize and capture inputs; its errors must not select
        # another engine or restart a build that may already have side effects.
        plan = native.plan()
        messages = build_native_index(builder._table, plan, concurrency, ray_remote_args)
        messages.extend(plan.replacement_messages())
        return messages
    return native.build()


def build_native_index_shard(table, shard):
    """Execute captured metadata in Core; workers never replan or publish."""
    native = _native_table(table).new_global_index_build_builder()
    return native.build_shard(shard)
