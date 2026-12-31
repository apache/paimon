################################################################################
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
# limitations under the License.
################################################################################

"""Shared MERGE input validation and normalization without table execution."""

from dataclasses import dataclass, field
from typing import Any, List, Set, Tuple

from pypaimon.table.table import Table


def check_merge_backend(table, source):
    from pypaimon.table.table_factory import is_rust_table
    if _is_table_like(source) and is_rust_table(table) != is_rust_table(source):
        raise ValueError('MERGE source and target tables must use the same execution backend')


@dataclass(frozen=True)
class MergeActions:
    """Ordered join keys and resolved clauses, before reading the source."""
    on: List[Tuple[str, str]]
    matched: List[Any] = field(default_factory=list)
    inserts: List[Any] = field(default_factory=list)
    required: Set[str] = field(default_factory=set)
    self_merge: bool = False
    read_columns: Tuple[str, ...] = ()

    @property
    def target_keys(self):
        return [target for target, _ in self.on]

    @property
    def source_keys(self):
        return [source for _, source in self.on]

    @property
    def source_to_target(self):
        return [(source, target) for target, source in self.on]


def _same_read_view(target_table, source):
    return (_is_table_like(source) and _same_table(target_table, source)
            and not _has_selected_read_view(target_table) and not _has_selected_read_view(source))


def _has_selected_read_view(table):
    from pypaimon.common.options.core_options import CoreOptions
    from pypaimon.snapshot.time_travel_util import INCREMENTAL_SCAN_KEYS, SCAN_KEYS

    options = table.options()
    return (table.is_snapshot_pinned()
            or options.get(CoreOptions.SCAN_MODE.key(), 'default') not in ('default', 'latest-full', 'full')
            or any(key in options for key in SCAN_KEYS + INCREMENTAL_SCAN_KEYS))


def _is_table_like(obj) -> bool:
    return isinstance(obj, Table)


def _same_table(left, right) -> bool:
    if left is right:
        return True
    return left.location() == right.location() and left.identifier == right.identifier
