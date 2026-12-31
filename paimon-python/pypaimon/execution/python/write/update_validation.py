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

from typing import Any, Mapping, Optional, Sequence

from pypaimon.common.options.core_options import CoreOptions


def _validate_predicate_update(
        self, assignments: Mapping[str, Any], read_columns: Optional[Sequence[str]],
        has_callable: bool, has_array: bool):
    if not self.table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED):
        raise ValueError("update_by_predicate requires 'data-evolution.enabled' = 'true'.")
    if not self.table.options.get(CoreOptions.ROW_TRACKING_ENABLED):
        raise ValueError("update_by_predicate requires 'row-tracking.enabled' = 'true'.")
    if not assignments:
        raise ValueError('assignments must not be empty.')
    if read_columns and (not has_callable):
        raise ValueError('read_columns requires a callable assignment.')
    if has_callable:
        if has_array:
            raise ValueError('Callable assignments cannot be combined with Arrow array assignments.')
        if not read_columns:
            raise ValueError('Callable assignments require read_columns.')
        for col in read_columns:
            if col not in self.table.field_names:
                raise ValueError(f'Read column {col} is not in table schema.')
    partition_keys = set(self.table.partition_keys)
    for col in assignments:
        if col not in self.table.field_names:
            raise ValueError(f'Column {col} is not in table schema.')
        if col in partition_keys:
            raise ValueError(f"update_by_predicate does not support updating partition column '{col}'.")


def validate_upsert(table, keys, columns):
    """Validate operation-level arguments before opening the input iterator."""
    if not table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED):
        raise ValueError("upsert_by_key requires 'data-evolution.enabled' = 'true'.")
    if not table.options.get(CoreOptions.ROW_TRACKING_ENABLED):
        raise ValueError("upsert_by_key requires 'row-tracking.enabled' = 'true'.")
    if not keys:
        raise ValueError('upsert_keys must not be empty.')
    for key in keys:
        if key not in table.field_dict:
            raise ValueError(f"upsert_key '{key}' is not in table schema fields: {table.field_names}")
    if not columns:
        raise ValueError('column_names cannot be empty')
    for col in columns:
        if col not in table.field_dict:
            raise ValueError(f"Column '{col}' in update_cols is not in table schema fields: {table.field_names}")
