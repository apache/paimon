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

"""Pin and reuse the core lookup index for Ray workers."""


def prepare_lookup(table, key):
    from pypaimon.execution.native.read.builder import _native_read_builder
    from pypaimon.execution.native.metadata import _snapshot
    lookup = _native_read_builder(table).new_indexed_lookup(key)
    return table.copy_with_snapshot(_snapshot(lookup.snapshot()))


class LookupIndex:
    def __init__(self, table, key):
        from pypaimon.execution.native.read.builder import _native_read_builder
        self.table = table
        self.lookup = _native_read_builder(table).new_indexed_lookup(key)

    def plan(self, builder, predicate):
        from pypaimon.execution.native.read.plan import _from_native_plan
        return _from_native_plan(self.table, self.lookup.plan(predicate.literals))

    def close(self):
        self.lookup = None
