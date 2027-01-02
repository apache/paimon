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

"""Shared request semantics for creating and dropping global indexes."""

from typing import List, Sequence, Union

from pypaimon.globalindex.index_types import SINGLE_COLUMN_INDEX_TYPES


class _IndexRequest:
    def __init__(self, table, index_column, index_type, partition_filter, partitions):
        if partition_filter is not None and partitions is not None:
            raise ValueError("partition_filter and partitions are mutually exclusive.")
        self._table = table
        fields = table.field_dict
        self._index_columns = _normalize_index_columns(index_column, fields)
        self._index_type = index_type.lower().strip()
        self._partition_filter = partition_filter
        self._partitions = partitions

        if len(self._index_columns) > 1 and self._index_type in SINGLE_COLUMN_INDEX_TYPES:
            raise ValueError("Index type '%s' requires exactly one index column." % self._index_type)
        for column in self._index_columns:
            if column not in fields:
                raise ValueError(
                    "Column '%s' does not exist in table '%s'."
                    % (column, self._table.identifier)
                )


def _normalize_index_columns(index_column: Union[str, Sequence[str]], fields) -> List[str]:
    # As in Rust, a literal field name wins over the comma-separated shorthand.
    if isinstance(index_column, str):
        columns = [index_column] if index_column in fields else [c.strip() for c in index_column.split(",")]
    elif isinstance(index_column, Sequence):
        columns = list(index_column)
    else:
        raise ValueError("Expected an index column name or a sequence of names.")
    if not columns:
        raise ValueError("At least one index column is required.")
    if any(not isinstance(c, str) or not c.strip() for c in columns):
        raise ValueError("Each index column must be a non-empty string.")
    if len(set(columns)) != len(columns):
        raise ValueError("Duplicate global index column.")
    return columns
