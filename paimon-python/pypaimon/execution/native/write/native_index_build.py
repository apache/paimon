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

"""Global-index changes delegated to Rust, retaining Python's commit API."""

from pypaimon.execution.native.read.builder import _predicate_to_native
from pypaimon.execution.native.table import _native_table, _options_to_native


def _configure(native, request, partition_filter):
    native.with_index_columns(request._index_columns).with_index_type(request._index_type)
    if partition_filter is not None:
        native.with_partition_filter(_predicate_to_native(partition_filter))


def build_native_global_index_drop(request, partition_filter, *, execute, dry_run=False):
    native = _native_table(request._table).new_global_index_drop_builder()
    _configure(native, request, partition_filter)
    return native.with_dry_run(dry_run).execute() if execute else native.build()


def build_native_global_index(builder, partition_filter, *, execute, execution="local", concurrency=None,
                              ray_remote_args=None):
    """Rust owns validation, snapshot selection, shard planning and file generation."""
    table = builder._table
    # Keep build parameters separate from schema defaults: alias precedence is
    # resolved within each source, then explicit build parameters win.
    options = _options_to_native(builder._user_options)
    table_overrides = {key: None for key, value in builder._user_options.items() if value is None}
    native_table = table.copy_without_time_travel(table_overrides) if table_overrides else table
    native = _native_table(native_table).new_global_index_build_builder()
    _configure(native, builder, partition_filter)
    native.with_options(options)
    if execution == "ray":
        from pypaimon.execution.common.commit import commit_index_changes
        from pypaimon.ray.global_index_build import build_native_index
        # Planning may authorize and capture inputs; its errors must not select
        # another engine or restart a build that may already have side effects.
        plan = native.plan()
        messages = build_native_index(builder._table, plan, concurrency, ray_remote_args)
        messages.extend(plan.replacement_messages())
        return commit_index_changes(table, messages) if execute else messages
    return native.execute() if execute else native.build()


def build_native_index_shard(table, shard):
    """Execute captured metadata in Core; workers never replan or publish."""
    native = _native_table(table).new_global_index_build_builder()
    return native.build_shard(shard)
