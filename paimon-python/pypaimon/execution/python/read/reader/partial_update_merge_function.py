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

"""Merge function for the ``partial-update`` merge engine on PK tables.

Rows sharing a primary key are merged left-to-right, taking the latest
non-null value per non-PK field. ``DeduplicateMergeFunction`` keeps
only the latest row; ``PartialUpdateMergeFunction`` instead lets later
writes "fill in" fields the earlier writes left null, so users can
write the same logical record across multiple commits with different
sets of non-null columns.

This is the **core merge semantics only**, plus retract handling for
``partial-update.remove-record-on-delete``. The upstream engine also
supports per-field aggregator overrides (``fields.<name>.aggregate-
function``), sequence groups (``fields.<name>.sequence-group``),
``ignore-delete`` and ``partial-update.remove-record-on-sequence-
group``; none of those are implemented in pypaimon yet, so retract
rows still raise ``NotImplementedError`` at ``add`` time when
``remove-record-on-delete`` is off.
"""

from typing import Any, List, Optional

from pypaimon.table.row.key_value import KeyValue
from pypaimon.table.row.row_kind import RowKind


class PartialUpdateMergeFunction:
    """A MergeFunction where the key is the primary key (unique) and the
    value is merged across all rows for that key by taking the latest
    non-null value per non-PK field.

    Mirrors the ``MergeFunction`` protocol used by ``SortMergeReader``:
    ``reset`` (between groups of same-key rows), ``add`` (one row at a
    time, oldest to newest), ``get_result`` (after the group is
    exhausted).
    """

    def __init__(self, key_arity: int, value_arity: int,
                 nullables: Optional[List[bool]] = None,
                 value_field_names: Optional[List[str]] = None,
                 remove_record_on_delete: bool = False):
        self._key_arity = key_arity
        self._value_arity = value_arity
        # Per-value-field nullable flags, parallel to value indices. When
        # ``None``, no nullability check runs (preserves the contract for
        # direct callers that don't have schema info handy). When given,
        # the schema's NOT NULL declaration is enforced on every add():
        # a null input on a NOT NULL field raises rather than being
        # silently absorbed.
        if nullables is not None and len(nullables) != value_arity:
            raise ValueError(
                "nullables length {} does not match value_arity {}".format(
                    len(nullables), value_arity))
        self._nullables = nullables
        # Optional value-field names, parallel to value indices. When
        # given, the NOT-NULL error message uses the field name instead
        # of a bare position to make the failure actionable.
        if value_field_names is not None \
                and len(value_field_names) != value_arity:
            raise ValueError(
                "value_field_names length {} does not match "
                "value_arity {}".format(
                    len(value_field_names), value_arity))
        self._value_field_names = value_field_names
        # ``partial-update.remove-record-on-delete``: a DELETE row removes
        # the whole record instead of being rejected. Mirrors the Java
        # ``removeRecordOnDelete`` flag.
        self._remove_record_on_delete = remove_record_on_delete
        # Lazily allocated on first add(); ``None`` means "no rows yet".
        self._accumulator: Optional[List[Any]] = None
        # Reference to the most recently added kv. We use it only to
        # propagate the key + sequence_number into the result row, and we
        # snapshot those two values into a fresh tuple in ``get_result()``
        # so the result is not aliased to upstream's reused KeyValue.
        self._latest_kv: Optional[KeyValue] = None
        # A DELETE row removes the whole record; reset on every add() so a
        # newer INSERT after a DELETE revives the row (Java resets
        # ``currentDeleteRow`` at the top of ``add``).
        self._current_delete_row = False
        # Whether any add-kind row was seen for the current key. A group
        # that only contains retract rows still yields a DELETE result.
        self._meet_insert = False
        # Whether the accumulator has been seeded from a row yet; the first
        # retract seeds it so a retract-only group carries that row's
        # values (and its NOT NULL constraints are validated).
        self._not_null_column_filled = False

    def reset(self) -> None:
        self._accumulator = None
        self._latest_kv = None
        self._current_delete_row = False
        self._meet_insert = False
        self._not_null_column_filled = False

    def add(self, kv: KeyValue) -> None:
        row_kind_byte = kv.value_row_kind_byte
        if not RowKind.is_add_byte(row_kind_byte):
            self._add_retract(kv, row_kind_byte)
            return

        if self._current_delete_row:
            # The record was removed by an earlier delete, so this add starts
            # a new row instead of filling the deleted row's null fields.
            # Java resets ``currentDeleteRow`` here (and only here) -- a
            # DELETE followed by an UPDATE_BEFORE must stay a DELETE.
            self._current_delete_row = False
            self._accumulator = None

        # The accumulator starts as all-null and each add() writes
        # non-null inputs; null inputs are absorbed -- except when the
        # schema marks the field NOT NULL, in which case we raise so
        # the violation surfaces at write time instead of producing a
        # row that breaks the schema invariant.
        if self._accumulator is None:
            self._accumulator = [None] * self._value_arity
        for i in range(self._value_arity):
            v = kv.value.get_field(i)
            if v is not None:
                self._accumulator[i] = v
            elif self._nullables is not None and not self._nullables[i]:
                raise self._not_null_error(i)
        self._latest_kv = kv
        self._meet_insert = True
        self._not_null_column_filled = True

    def _add_retract(self, kv: KeyValue, row_kind_byte: int) -> None:
        """Handle a DELETE / UPDATE_BEFORE row.

        With ``remove-record-on-delete`` enabled a DELETE removes the
        whole record: the accumulator is replaced by the delete row's
        values and the result is emitted as DELETE. UPDATE_BEFORE is
        dropped. Mirrors Java's retract branch.
        """
        if not self._remove_record_on_delete:
            # Retract handling needs ignore-delete or
            # partial-update.remove-record-on-delete; the former is not
            # implemented in pypaimon yet, so refuse the row rather than
            # silently swallow it.
            raise NotImplementedError(
                "PartialUpdateMergeFunction received a {} row; pypaimon "
                "only handles retract rows when "
                "'partial-update.remove-record-on-delete' is enabled "
                "('ignore-delete' is not implemented yet).".format(
                    RowKind(row_kind_byte).name)
            )

        self._latest_kv = kv
        if not self._not_null_column_filled:
            self._accumulator = self._init_row(kv)
            self._not_null_column_filled = True
        if row_kind_byte == RowKind.DELETE.value:
            self._current_delete_row = True
            self._accumulator = self._init_row(kv)

    def _init_row(self, kv: KeyValue) -> List[Any]:
        """Copy every value field of ``kv``, validating NOT NULL columns."""
        row = []
        for i in range(self._value_arity):
            value = kv.value.get_field(i)
            if value is None and self._nullables is not None \
                    and not self._nullables[i]:
                raise self._not_null_error(i)
            row.append(value)
        return row

    def _not_null_error(self, index: int) -> ValueError:
        field_ref = "'{}'".format(self._value_field_names[index]) \
            if self._value_field_names is not None \
            else "at index {}".format(index)
        return ValueError(
            "Partial-update received NULL for non-nullable field {}. "
            "Declare the field nullable in the table schema if writes can "
            "leave it unset, or supply a value.".format(field_ref))

    def get_result(self) -> Optional[KeyValue]:
        if self._accumulator is None or self._latest_kv is None:
            return None

        kv = self._latest_kv
        # Snapshot the key as a fresh tuple — we cannot keep a reference
        # to ``kv`` because upstream readers (e.g. KeyValueWrapReader)
        # reuse a single KeyValue instance and mutate its underlying
        # row_tuple between calls. Building a fresh tuple here means the
        # result we return is decoupled from any subsequent iteration.
        key_values = tuple(
            kv.key.get_field(i) for i in range(self._key_arity)
        )
        row_kind = RowKind.DELETE \
            if self._current_delete_row or not self._meet_insert \
            else RowKind.INSERT
        result_row = key_values + (
            kv.sequence_number,
            row_kind.value,
        ) + tuple(self._accumulator)

        result = KeyValue(self._key_arity, self._value_arity)
        result.replace(result_row)
        return result
