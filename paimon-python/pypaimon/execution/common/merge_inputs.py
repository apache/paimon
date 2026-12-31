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

from dataclasses import dataclass
from typing import Any, Dict, Optional

from pypaimon.table.special_fields import SpecialFields
from pypaimon.table.table import Table


@dataclass
class _NormalizedClause:
    spec: Dict[str, Any]
    condition: Optional[str] = None
    delete: bool = False


def prepare_merge(table, source, on, matched, inserts, user, identifier, *, stream, owner=None):
    from pypaimon.table.table_factory import is_rust_table
    if _is_table_like(source) and is_rust_table(table) != is_rust_table(source):
        raise ValueError('MERGE source and target tables must use the same execution backend')
    return table._write.merge_into(
        table, source, on, matched, inserts, user, identifier, stream=stream, owner=owner)


def _is_self_merge(target_table, source, target_on, source_on) -> bool:
    row_id_name = SpecialFields.ROW_ID.name
    return target_on == [row_id_name] and source_on == [row_id_name] and _same_read_view(target_table, source)


def _same_read_view(target_table, source):
    return (_is_table_like(source) and _same_table(target_table, source)
            and (source is target_table or not (
                _has_selected_read_view(target_table) or _has_selected_read_view(source))))


def _has_selected_read_view(table):
    from pypaimon.snapshot.time_travel_util import SCAN_KEYS
    return table.is_snapshot_pinned() or not set(SCAN_KEYS).isdisjoint(table.options())


def _is_table_like(obj) -> bool:
    return isinstance(obj, Table)


def _same_table(left, right) -> bool:
    if left is right:
        return True
    return left.location() == right.location() and left.identifier == right.identifier
