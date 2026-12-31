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

from typing import List, Optional, Sequence, Union

from pypaimon.common.predicate import Predicate
from pypaimon.globalindex.full_text_options import FULL_TEXT_IDENTIFIER
from pypaimon.globalindex.index_types import BITMAP_IDENTIFIER, LUMINA_IDENTIFIERS
from pypaimon.globalindex.vindex_options import VINDEX_IDENTIFIERS


# Other engines can publish multi-column indexes, e.g. es-index, for metadata-only drops.
_SINGLE_COLUMN_TYPES = VINDEX_IDENTIFIERS + LUMINA_IDENTIFIERS + (BITMAP_IDENTIFIER, FULL_TEXT_IDENTIFIER)


class _IndexRequest:
    def __init__(self, table, index_column, index_type, partition_filter, partitions):
        if partition_filter is not None and partitions is not None:
            raise ValueError("partition_filter and partitions are mutually exclusive.")
        self._table = table
        self._index_columns = _normalize_index_columns(index_column, table.field_dict)
        self._index_type = index_type.lower().strip()
        self._partition_filter = partition_filter
        self._partitions = partitions

        if len(self._index_columns) > 1 and self._index_type in _SINGLE_COLUMN_TYPES:
            raise ValueError("Index type '%s' requires exactly one index column." % self._index_type)
        for column in self._index_columns:
            if column not in self._table.field_dict:
                raise ValueError(
                    "Column '%s' does not exist in table '%s'."
                    % (column, self._table.identifier)
                )

    def _run(self, operation, *, execute=False, **kwargs):
        from pypaimon.common.options.core_options import CoreOptions, StartupMode
        from pypaimon.snapshot.time_travel_util import INCREMENTAL_SCAN_KEYS, SCAN_KEYS

        options = self._table.options.to_map()
        mode = self._table.options.get(CoreOptions.SCAN_MODE)
        if (self._table.is_snapshot_pinned()
                or any(options.get(key) is not None for key in SCAN_KEYS + INCREMENTAL_SCAN_KEYS)
                or mode not in (StartupMode.DEFAULT, StartupMode.LATEST, StartupMode.LATEST_FULL, StartupMode.FULL)):
            raise ValueError("Global index changes require a full view of the branch head.")

        selection = self._resolve_partition_filter()
        if selection is not None:
            constant = selection.constant_value()
            if constant is False:
                return 0 if execute else []
            if constant is True:
                selection = None
        return operation(self, selection, execute=execute, **kwargs)

    def _resolve_partition_filter(self) -> Optional[Predicate]:
        import pyarrow as pa
        from pypaimon.common.predicate_builder import PredicateBuilder
        from pypaimon.common.predicate_utils import partition_selector, unwrap_encoded_scalar

        if self._partition_filter is not None:
            if not isinstance(self._partition_filter, Predicate):
                raise ValueError("partition_filter requires a Predicate. Pass partition specs via partitions.")
            return partition_selector(self._table, self._partition_filter)
        if self._partitions is None:
            return None

        partitions = self._partitions
        if isinstance(partitions, dict):
            partitions = [partitions]

        predicate_builder = PredicateBuilder(self._table.partition_keys_fields)
        partition_predicates = []
        for partition in partitions:
            if not isinstance(partition, dict):
                raise ValueError("Each index partition spec must be a dictionary.")
            if not partition:
                raise ValueError("An index partition spec cannot be empty.")
            sub_predicates = []
            for key, value in partition.items():
                if key not in self._table.partition_keys:
                    raise ValueError(
                        "Partition spec key '%s' is not a partition column. "
                        "Partition keys are: %s"
                        % (key, list(self._table.partition_keys))
                    )
                value = unwrap_encoded_scalar(value)
                if value is None or (isinstance(value, pa.Scalar) and not value.is_valid):
                    sub_predicates.append(predicate_builder.is_null(key))
                else:
                    sub_predicates.append(predicate_builder.equal(key, value))
            partition_predicates.append(predicate_builder.and_predicates(sub_predicates))
        if not partition_predicates:
            return predicate_builder.always_false()
        return partition_selector(self._table, predicate_builder.or_predicates(partition_predicates))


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
