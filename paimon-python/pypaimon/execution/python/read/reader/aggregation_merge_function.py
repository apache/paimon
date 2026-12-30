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

"""Merge function for the ``aggregation`` merge engine.

Rows sharing a primary key are folded across each non-PK field by the
per-field :class:`FieldAggregator` configured in table options.
``DeduplicateMergeFunction`` keeps only the latest row;
``PartialUpdateMergeFunction`` lets later writes "fill in" fields the
earlier writes left null; ``AggregateMergeFunction`` runs an actual
aggregation (sum / max / min / last_value / ...) per column.

DELETE / UPDATE_BEFORE rows are retracted from each field through
:meth:`FieldAggregator.retract`, like Java; aggregators without retract
support raise unless ``fields.<field>.ignore-retract`` is set. When
``aggregation.remove-record-on-delete`` is enabled, a ``DELETE`` row
removes the whole record (and subsequent records start a fresh
aggregate), while ``UPDATE_BEFORE`` still retracts through
:meth:`FieldAggregator.retract`. The ``rbm64`` aggregator is not
supported yet and is rejected up-front in
:mod:`pypaimon.execution.python.read.merge_engine_support`.
"""

from typing import Any, List, Optional

from pypaimon.execution.python.common import table_options as py_options
from pypaimon.execution.python.read.reader.aggregate import create_field_aggregator
from pypaimon.execution.python.read.reader.aggregate.aggregators import (
    NAME_LAST_NON_NULL_VALUE,
    NAME_LAST_VALUE,
    NAME_PRIMARY_KEY,
)
from pypaimon.execution.python.read.reader.aggregate.field_aggregator import (
    FieldAggregator,
    FieldIgnoreRetractAgg,
)
from pypaimon.schema.data_types import DataField
from pypaimon.execution.python.table.row.key_value import KeyValue
from pypaimon.table.row.row_kind import RowKind


# ---------------------------------------------------------------------------
# Aggregator-list construction helpers. Live in this module (rather than
# in split_read.py) so they can be exercised directly by unit tests.
# ---------------------------------------------------------------------------


def resolve_agg_func_name(field_name, primary_keys, options_map,
                          sequence_fields=()):
    """Pick the aggregator identifier for ``field_name`` using the same
    precedence as Java ``AggregateMergeFunction.getAggFuncName``:

    1. Sequence fields use ``last_value`` (no aggregation -- the
       sequence column just carries the latest-by-sequence value).
    2. Primary-key columns use ``primary_key`` (identity).
    3. Otherwise, field-level ``fields.<f>.aggregate-function``
       overrides everything.
    4. Otherwise, the table-wide ``fields.default-aggregate-function``.
    5. Otherwise, the system default ``last_non_null_value``.

    Sequence fields take precedence over the table-wide
    ``fields.default-aggregate-function``, matching Java: the value of a
    ``sequence.field`` column must not be aggregated. An *explicit*
    ``fields.<seq>.aggregate-function`` on a sequence column is rejected
    up-front (see ``merge_engine_support.check_sequence_field_valid``), so
    it never reaches this precedence.
    """
    if field_name in sequence_fields:
        return NAME_LAST_VALUE
    if field_name in primary_keys:
        return NAME_PRIMARY_KEY
    return (
        options_map.get("fields.{}.aggregate-function".format(field_name))
        or options_map.get("fields.default-aggregate-function")
        or NAME_LAST_NON_NULL_VALUE
    )


def build_field_aggregators(
    value_fields: List[DataField],
    primary_keys: List[str],
    core_options,
) -> List[FieldAggregator]:
    """Build the per-column aggregator list parallel to ``value_fields``.

    Resolves the identifier for each field via :func:`resolve_agg_func_name`
    and instantiates the aggregator through the registry. Type validation
    for aggregators that care (``sum`` requires numeric, ``bool_or`` /
    ``bool_and`` require boolean) runs inside the registered factory, so
    misconfigured tables fail here rather than at first row.
    """
    options_map = core_options.to_map()
    pk_set = set(primary_keys)
    sequence_fields = set(py_options.sequence_field(core_options))
    aggregators = []
    for field in value_fields:
        agg_name = resolve_agg_func_name(
            field.name, pk_set, options_map, sequence_fields)
        aggregators.append(
            create_field_aggregator(
                field.type, field.name, agg_name, core_options
            )
        )
    return aggregators


# ---------------------------------------------------------------------------
# Merge function
# ---------------------------------------------------------------------------


class AggregateMergeFunction:
    """A MergeFunction where the key is the primary key (unique) and
    each non-PK column is reduced across the rows for that key by its
    configured :class:`FieldAggregator`.

    Follows the same ``MergeFunction`` protocol used by
    :class:`SortMergeReaderWithMinHeap`: :meth:`reset` between groups
    of same-key rows, :meth:`add` one row at a time (oldest to
    newest), :meth:`get_result` after the group is exhausted.
    """

    def __init__(self,
                 key_arity: int,
                 value_arity: int,
                 field_aggregators: List[FieldAggregator],
                 nullables: Optional[List[bool]] = None,
                 value_field_names: Optional[List[str]] = None,
                 remove_record_on_delete: bool = False):
        if len(field_aggregators) != value_arity:
            raise ValueError(
                "field_aggregators length {} does not match value_arity "
                "{}".format(len(field_aggregators), value_arity)
            )
        if nullables is not None and len(nullables) != value_arity:
            raise ValueError(
                "nullables length {} does not match value_arity {}".format(
                    len(nullables), value_arity)
            )
        if value_field_names is not None and len(value_field_names) != value_arity:
            raise ValueError(
                "value_field_names length {} does not match value_arity {}".format(
                    len(value_field_names), value_arity)
            )
        if remove_record_on_delete:
            for i, agg in enumerate(field_aggregators):
                if isinstance(agg, FieldIgnoreRetractAgg):
                    field_ref = (
                        value_field_names[i]
                        if value_field_names is not None
                        else "<field>"
                    )
                    raise ValueError(
                        "aggregation.remove-record-on-delete and fields.{}.ignore-retract "
                        "have conflicting behavior so should not be enabled at the same time.".format(
                            field_ref)
                    )
        self._key_arity = key_arity
        self._value_arity = value_arity
        self._field_aggregators = field_aggregators
        self._nullables = nullables
        self._value_field_names = value_field_names
        self._remove_record_on_delete = remove_record_on_delete
        # Parallel to value indices. Reset at the start of every key
        # group; updated in-place as ``add()`` calls feed rows in.
        self._accumulators: List[Any] = [None] * value_arity
        # Reference to the most recently added kv. Used only to
        # propagate the key + sequence_number into the result row; we
        # snapshot those values into a fresh tuple in ``get_result()``
        # so the result is not aliased to upstream's reused KeyValue.
        self._latest_kv: Optional[KeyValue] = None
        self._current_delete_row: bool = False

    def reset(self) -> None:
        self._accumulators = [None] * self._value_arity
        for agg in self._field_aggregators:
            agg.reset()
        self._latest_kv = None
        self._current_delete_row = False

    def _init_row(self, value_row: Any) -> None:
        for i in range(self._value_arity):
            val = value_row.get_field(i)
            if val is None and self._nullables is not None and not self._nullables[i]:
                field_desc = (
                    "'{}'".format(self._value_field_names[i])
                    if self._value_field_names is not None
                    else "at index {}".format(i)
                )
                raise ValueError("Field {} cannot be null".format(field_desc))
            self._accumulators[i] = val

    def add(self, kv: KeyValue) -> None:
        if self._current_delete_row:
            self._accumulators = [None] * self._value_arity
            for agg in self._field_aggregators:
                agg.reset()
        self._current_delete_row = False

        if self._remove_record_on_delete and kv.value_row_kind_byte == RowKind.DELETE.value:
            self._current_delete_row = True
            self._init_row(kv.value)
            self._latest_kv = kv
            return

        is_retract = not RowKind.is_add_byte(kv.value_row_kind_byte)
        for i, agg in enumerate(self._field_aggregators):
            input_val = kv.value.get_field(i)
            if is_retract:
                self._accumulators[i] = agg.retract(self._accumulators[i], input_val)
            else:
                self._accumulators[i] = agg.agg(self._accumulators[i], input_val)
        self._latest_kv = kv

    def get_result(self) -> Optional[KeyValue]:
        if self._latest_kv is None:
            return None

        kv = self._latest_kv
        # Snapshot the key as a fresh tuple — we cannot keep a reference
        # to ``kv`` because upstream readers (e.g. KeyValueWrapReader)
        # reuse a single KeyValue instance and mutate its underlying
        # row_tuple between calls. Building a fresh tuple here means
        # the result we return is decoupled from any subsequent
        # iteration.
        key_values = tuple(
            kv.key.get_field(i) for i in range(self._key_arity)
        )
        row_kind = (
            RowKind.DELETE.value if self._current_delete_row
            else RowKind.INSERT.value
        )
        result_row = key_values + (
            kv.sequence_number,
            row_kind,
        ) + tuple(self._accumulators)

        result = KeyValue(self._key_arity, self._value_arity)
        result.replace(result_row)
        return result
