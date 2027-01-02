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

def new_read_builder(table, *, predicate=None, limit=None, update_read=False):
    """Bind only this read. An explicitly empty snapshot must stay empty."""
    builder = table._native.new_read_builder()
    if table.is_snapshot_pinned():
        builder.with_snapshot(table.resolve_snapshot())
        if table._read_full_scan:
            builder.with_full_scan()
    if update_read:
        builder.for_update()
    if predicate is not None:
        builder.with_filter(predicate)
    if limit is not None:
        builder.with_limit(limit)
    return builder
