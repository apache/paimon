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

"""Direct unit tests for ``PartialUpdateMergeFunction``.

Drives the merge function with synthetic ``KeyValue`` instances so the
contract is pinned down without going through the full read pipeline.
The end-to-end behaviour on real PK tables is exercised separately in
``test_partial_update_e2e.py``.
"""

import unittest

from pypaimon.execution.python.read.reader.partial_update_merge_function import (PartialUpdateMergeFunction)
from pypaimon.table.row.key_value import KeyValue
from pypaimon.table.row.row_kind import RowKind


def _kv(key, seq, row_kind, value):
    """Build a fresh KeyValue for a (key, sequence, row_kind, value) tuple.

    ``key`` and ``value`` are tuples of primitives — the helper handles
    layout (key, seq, row_kind_byte, value) so individual tests can stay
    focused on the merge semantics.
    """
    kv = KeyValue(key_arity=len(key), value_arity=len(value))
    kv.replace(tuple(key) + (seq, row_kind.value) + tuple(value))
    return kv


def _result_value(kv):
    """Extract the value tuple out of a KeyValue produced by get_result()."""
    return tuple(kv.value.get_field(i) for i in range(kv.value_arity))


def _result_key(kv):
    return tuple(kv.key.get_field(i) for i in range(kv.key_arity))


class PartialUpdateMergeFunctionTest(unittest.TestCase):

    def test_single_insert_returns_value(self):
        mf = PartialUpdateMergeFunction(key_arity=1, value_arity=2)
        mf.reset()
        mf.add(_kv((1,), 100, RowKind.INSERT, ('a', 'x')))
        result = mf.get_result()

        self.assertIsNotNone(result)
        self.assertEqual(_result_key(result), (1,))
        self.assertEqual(_result_value(result), ('a', 'x'))
        self.assertEqual(result.sequence_number, 100)
        self.assertEqual(result.value_row_kind_byte, RowKind.INSERT.value)

    def test_second_insert_overwrites_non_null(self):
        mf = PartialUpdateMergeFunction(key_arity=1, value_arity=2)
        mf.reset()
        mf.add(_kv((1,), 100, RowKind.INSERT, ('a', None)))
        mf.add(_kv((1,), 101, RowKind.INSERT, ('b', None)))

        result = mf.get_result()
        self.assertEqual(_result_value(result), ('b', None))
        # Sequence number tracks the latest add().
        self.assertEqual(result.sequence_number, 101)

    def test_second_insert_fills_in_null(self):
        mf = PartialUpdateMergeFunction(key_arity=1, value_arity=2)
        mf.reset()
        mf.add(_kv((1,), 100, RowKind.INSERT, ('a', None)))
        mf.add(_kv((1,), 101, RowKind.INSERT, (None, 'x')))

        result = mf.get_result()
        self.assertEqual(_result_value(result), ('a', 'x'))

    def test_third_insert_continues_merge(self):
        mf = PartialUpdateMergeFunction(key_arity=1, value_arity=3)
        mf.reset()
        mf.add(_kv((1,), 100, RowKind.INSERT, ('a', None, None)))
        mf.add(_kv((1,), 101, RowKind.INSERT, (None, 'b', None)))
        mf.add(_kv((1,), 102, RowKind.INSERT, (None, None, 'c')))

        result = mf.get_result()
        self.assertEqual(_result_value(result), ('a', 'b', 'c'))

    def test_later_null_does_not_clobber_earlier_value(self):
        mf = PartialUpdateMergeFunction(key_arity=1, value_arity=2)
        mf.reset()
        mf.add(_kv((1,), 100, RowKind.INSERT, ('a', 'x')))
        mf.add(_kv((1,), 101, RowKind.INSERT, (None, None)))

        result = mf.get_result()
        self.assertEqual(_result_value(result), ('a', 'x'))

    def test_reset_between_keys(self):
        mf = PartialUpdateMergeFunction(key_arity=1, value_arity=2)

        mf.reset()
        mf.add(_kv((1,), 100, RowKind.INSERT, ('a', 'x')))
        first = mf.get_result()
        self.assertEqual(_result_key(first), (1,))
        self.assertEqual(_result_value(first), ('a', 'x'))

        mf.reset()
        mf.add(_kv((2,), 200, RowKind.INSERT, ('b', 'y')))
        second = mf.get_result()
        self.assertEqual(_result_key(second), (2,))
        self.assertEqual(_result_value(second), ('b', 'y'))

    def test_get_result_before_any_add_returns_none(self):
        mf = PartialUpdateMergeFunction(key_arity=1, value_arity=2)
        mf.reset()
        self.assertIsNone(mf.get_result())

    def test_update_after_is_treated_as_insert(self):
        # UPDATE_AFTER is treated as an "add" alongside INSERT in
        # non-sequence-group mode, matching the upstream contract.
        mf = PartialUpdateMergeFunction(key_arity=1, value_arity=2)
        mf.reset()
        mf.add(_kv((1,), 100, RowKind.INSERT, ('a', None)))
        mf.add(_kv((1,), 101, RowKind.UPDATE_AFTER, (None, 'x')))

        result = mf.get_result()
        self.assertEqual(_result_value(result), ('a', 'x'))

    def test_delete_row_raises_not_implemented(self):
        mf = PartialUpdateMergeFunction(key_arity=1, value_arity=2)
        mf.reset()
        mf.add(_kv((1,), 100, RowKind.INSERT, ('a', 'x')))
        with self.assertRaises(NotImplementedError) as cm:
            mf.add(_kv((1,), 101, RowKind.DELETE, (None, None)))
        self.assertIn('DELETE', str(cm.exception))
        self.assertIn('ignore-delete', str(cm.exception))

    def test_update_before_row_raises_not_implemented(self):
        mf = PartialUpdateMergeFunction(key_arity=1, value_arity=2)
        mf.reset()
        with self.assertRaises(NotImplementedError) as cm:
            mf.add(_kv((1,), 100, RowKind.UPDATE_BEFORE, (None, None)))
        self.assertIn('UPDATE_BEFORE', str(cm.exception))

    # -- partial-update.remove-record-on-delete --------------------------

    def test_delete_removes_whole_row(self):
        mf = PartialUpdateMergeFunction(
            key_arity=1, value_arity=2, remove_record_on_delete=True)
        mf.reset()
        mf.add(_kv((1,), 100, RowKind.INSERT, ('a', 'x')))
        mf.add(_kv((1,), 101, RowKind.DELETE, (None, None)))

        result = mf.get_result()
        self.assertEqual(result.value_row_kind_byte, RowKind.DELETE.value)
        # The delete row's values replace what earlier rows merged in.
        self.assertEqual(_result_value(result), (None, None))
        self.assertEqual(result.sequence_number, 101)

    def test_delete_row_values_are_kept(self):
        mf = PartialUpdateMergeFunction(
            key_arity=1, value_arity=2, remove_record_on_delete=True)
        mf.reset()
        mf.add(_kv((1,), 100, RowKind.INSERT, ('a', 'x')))
        mf.add(_kv((1,), 101, RowKind.DELETE, ('d', 'y')))

        result = mf.get_result()
        self.assertEqual(result.value_row_kind_byte, RowKind.DELETE.value)
        self.assertEqual(_result_value(result), ('d', 'y'))

    def test_insert_after_delete_revives_row(self):
        mf = PartialUpdateMergeFunction(
            key_arity=1, value_arity=2, remove_record_on_delete=True)
        mf.reset()
        mf.add(_kv((1,), 100, RowKind.INSERT, ('a', 'x')))
        mf.add(_kv((1,), 101, RowKind.DELETE, (None, None)))
        mf.add(_kv((1,), 102, RowKind.INSERT, ('b', None)))

        result = mf.get_result()
        self.assertEqual(result.value_row_kind_byte, RowKind.INSERT.value)
        self.assertEqual(_result_value(result), ('b', None))
        self.assertEqual(result.sequence_number, 102)

    def test_insert_after_delete_does_not_inherit_deleted_values(self):
        # Java builds a fresh row once a delete has removed the record, so a
        # later insert's null fields stay null instead of resurrecting the
        # deleted row's values.
        mf = PartialUpdateMergeFunction(
            key_arity=1, value_arity=2, remove_record_on_delete=True)
        mf.reset()
        mf.add(_kv((1,), 100, RowKind.INSERT, ('a', 'x')))
        mf.add(_kv((1,), 101, RowKind.DELETE, ('d', 'y')))
        mf.add(_kv((1,), 102, RowKind.INSERT, ('b', None)))

        result = mf.get_result()
        self.assertEqual(result.value_row_kind_byte, RowKind.INSERT.value)
        self.assertEqual(_result_value(result), ('b', None))
        self.assertEqual(result.sequence_number, 102)

    def test_delete_then_update_before_still_yields_delete(self):
        # Only an add-kind row clears the delete marker in Java; a trailing
        # UPDATE_BEFORE must not revive the record as an insert.
        mf = PartialUpdateMergeFunction(
            key_arity=1, value_arity=2, remove_record_on_delete=True)
        mf.reset()
        mf.add(_kv((1,), 100, RowKind.INSERT, ('a', 'x')))
        mf.add(_kv((1,), 101, RowKind.DELETE, ('d', 'y')))
        mf.add(_kv((1,), 102, RowKind.UPDATE_BEFORE, ('u', 'z')))

        result = mf.get_result()
        self.assertEqual(result.value_row_kind_byte, RowKind.DELETE.value)
        self.assertEqual(_result_value(result), ('d', 'y'))

    def test_insert_after_delete_validates_not_null_on_fresh_row(self):
        # The delete row's values are discarded, so a NOT NULL field the
        # reviving insert leaves unset is a violation even if the delete row
        # filled it.
        mf = PartialUpdateMergeFunction(
            key_arity=1, value_arity=2, nullables=[True, False],
            remove_record_on_delete=True)
        mf.reset()
        mf.add(_kv((1,), 100, RowKind.DELETE, (None, 'd')))
        with self.assertRaises(ValueError) as cm:
            mf.add(_kv((1,), 101, RowKind.INSERT, ('b', None)))
        self.assertIn("at index 1", str(cm.exception))

    def test_update_before_is_dropped(self):
        mf = PartialUpdateMergeFunction(
            key_arity=1, value_arity=2, remove_record_on_delete=True)
        mf.reset()
        mf.add(_kv((1,), 100, RowKind.INSERT, ('a', 'x')))
        mf.add(_kv((1,), 101, RowKind.UPDATE_BEFORE, (None, None)))

        result = mf.get_result()
        self.assertEqual(result.value_row_kind_byte, RowKind.INSERT.value)
        self.assertEqual(_result_value(result), ('a', 'x'))

    def test_delete_only_group_yields_delete(self):
        mf = PartialUpdateMergeFunction(
            key_arity=1, value_arity=2, remove_record_on_delete=True)
        mf.reset()
        mf.add(_kv((1,), 100, RowKind.DELETE, ('d', None)))

        result = mf.get_result()
        self.assertEqual(result.value_row_kind_byte, RowKind.DELETE.value)
        self.assertEqual(_result_value(result), ('d', None))

    def test_update_before_only_group_yields_delete(self):
        # No add-kind row was seen, so the result is a DELETE even though
        # UPDATE_BEFORE itself does not remove the record.
        mf = PartialUpdateMergeFunction(
            key_arity=1, value_arity=2, remove_record_on_delete=True)
        mf.reset()
        mf.add(_kv((1,), 100, RowKind.UPDATE_BEFORE, ('u', None)))

        result = mf.get_result()
        self.assertEqual(result.value_row_kind_byte, RowKind.DELETE.value)
        self.assertEqual(_result_value(result), ('u', None))

    def test_delete_with_null_on_not_null_field_raises(self):
        mf = PartialUpdateMergeFunction(
            key_arity=1, value_arity=2, nullables=[True, False],
            remove_record_on_delete=True)
        mf.reset()
        with self.assertRaises(ValueError) as cm:
            mf.add(_kv((1,), 100, RowKind.DELETE, ('d', None)))
        self.assertIn("at index 1", str(cm.exception))

    def test_reset_clears_delete_state(self):
        mf = PartialUpdateMergeFunction(
            key_arity=1, value_arity=2, remove_record_on_delete=True)
        mf.reset()
        mf.add(_kv((1,), 100, RowKind.DELETE, (None, None)))
        self.assertEqual(
            mf.get_result().value_row_kind_byte, RowKind.DELETE.value)

        mf.reset()
        mf.add(_kv((2,), 200, RowKind.INSERT, ('b', 'y')))
        result = mf.get_result()
        self.assertEqual(result.value_row_kind_byte, RowKind.INSERT.value)
        self.assertEqual(_result_value(result), ('b', 'y'))

    # -- Ports of Java PartialUpdateMergeFunctionTest ---------------------
    # Pin pypaimon's remove-record-on-delete semantics to the Java engine.
    # The value row is the full table row (key columns included), and
    # sequence numbers count up from 0, as in the Java test helpers.

    def test_java_delete_reproduce_correct_sequence_number(self):
        mf = PartialUpdateMergeFunction(
            key_arity=1, value_arity=5, remove_record_on_delete=True)
        mf.reset()
        mf.add(_kv((1,), 0, RowKind.INSERT, (1, 1, 1, 1, 1)))
        mf.add(_kv((1,), 1, RowKind.DELETE, (1, 1, 1, 1, 1)))

        self.assertEqual(mf.get_result().sequence_number, 1)

    def test_java_init_row_with_nullable_field_on_delete(self):
        mf = PartialUpdateMergeFunction(
            key_arity=1, value_arity=4, nullables=[False, False, True, True],
            remove_record_on_delete=True)
        mf.reset()
        mf.add(_kv((1,), 0, RowKind.INSERT, (1, 3, 5, 7)))
        mf.add(_kv((1,), 1, RowKind.DELETE, (1, 2, 2, None)))

        self.assertEqual(_result_value(mf.get_result()), (1, 2, 2, None))

    def test_java_remove_record_on_delete_ignores_update_before_until_insert(self):
        mf = PartialUpdateMergeFunction(
            key_arity=1, value_arity=2, remove_record_on_delete=True)
        mf.reset()
        mf.add(_kv((1,), 0, RowKind.INSERT, (1, 10)))
        mf.add(_kv((1,), 1, RowKind.DELETE, (1, 10)))
        mf.add(_kv((1,), 2, RowKind.UPDATE_BEFORE, (1, 10)))
        self.assertEqual(
            mf.get_result().value_row_kind_byte, RowKind.DELETE.value)

        mf.add(_kv((1,), 3, RowKind.INSERT, (1, 20)))
        result = mf.get_result()
        self.assertEqual(result.value_row_kind_byte, RowKind.INSERT.value)
        self.assertEqual(_result_value(result), (1, 20))

    def test_java_remove_record_on_delete_starts_a_new_row_after_delete(self):
        mf = PartialUpdateMergeFunction(
            key_arity=1, value_arity=3, remove_record_on_delete=True)
        mf.reset()
        mf.add(_kv((1,), 0, RowKind.INSERT, (1, 10, 100)))
        mf.add(_kv((1,), 1, RowKind.DELETE, (1, 10, 100)))
        mf.add(_kv((1,), 2, RowKind.INSERT, (1, None, 200)))
        self.assertEqual(_result_value(mf.get_result()), (1, None, 200))

        mf.add(_kv((1,), 3, RowKind.UPDATE_AFTER, (1, 30, None)))
        self.assertEqual(_result_value(mf.get_result()), (1, 30, 200))

    def test_result_is_decoupled_from_input_kv(self):
        """The merge function must build a fresh result tuple — upstream
        readers reuse a single KeyValue instance and call ``replace`` on
        each iteration, so holding a reference to the input is unsafe.
        """
        mf = PartialUpdateMergeFunction(key_arity=1, value_arity=2)
        mf.reset()
        kv = _kv((1,), 100, RowKind.INSERT, ('a', 'x'))
        mf.add(kv)
        result = mf.get_result()

        # Mutate the input's underlying tuple to simulate a reused
        # KeyValue being rebound to a different row.
        kv.replace((999, 999, RowKind.INSERT.value, 'evil', 'evil'))

        # The previously-returned result must NOT be affected.
        self.assertEqual(_result_key(result), (1,))
        self.assertEqual(_result_value(result), ('a', 'x'))

    # -- NOT-NULL input validation ----

    def test_first_insert_with_null_for_not_null_field_raises(self):
        """If the very first row writes null to a NOT NULL field, raise --
        the schema's NOT NULL declaration is enforced on every add()."""
        mf = PartialUpdateMergeFunction(
            key_arity=1, value_arity=2, nullables=[True, False])
        mf.reset()
        with self.assertRaises(ValueError) as cm:
            mf.add(_kv((1,), 1, RowKind.INSERT, ('a', None)))
        msg = str(cm.exception)
        # Without field names we fall back to the index, but the
        # actionable hint must still be there.
        self.assertIn("at index 1", msg)
        self.assertIn("Declare the field nullable", msg)

    def test_subsequent_insert_with_null_for_not_null_field_raises(self):
        """A later null on a NOT NULL field must also raise -- the
        NOT NULL check fires on every add(), not just the first one."""
        mf = PartialUpdateMergeFunction(
            key_arity=1, value_arity=2, nullables=[True, False])
        mf.reset()
        mf.add(_kv((1,), 1, RowKind.INSERT, ('a', 'x')))
        with self.assertRaises(ValueError) as cm:
            mf.add(_kv((1,), 2, RowKind.INSERT, (None, None)))
        self.assertIn("at index 1", str(cm.exception))

    def test_not_null_error_message_uses_field_name_when_given(self):
        """When ``value_field_names`` is supplied, the NOT-NULL error
        names the offending field so the message is directly actionable
        instead of citing a bare positional index."""
        mf = PartialUpdateMergeFunction(
            key_arity=1, value_arity=2,
            nullables=[True, False],
            value_field_names=['a', 'b'])
        mf.reset()
        with self.assertRaises(ValueError) as cm:
            mf.add(_kv((1,), 1, RowKind.INSERT, ('a', None)))
        msg = str(cm.exception)
        self.assertIn("'b'", msg)
        self.assertIn("Declare the field nullable", msg)

    def test_value_field_names_length_mismatch_raises(self):
        with self.assertRaises(ValueError):
            PartialUpdateMergeFunction(
                key_arity=1, value_arity=2,
                nullables=[True, True],
                value_field_names=['only_one'])

    def test_null_for_nullable_field_is_absorbed(self):
        """A null input on a nullable field is silently absorbed (existing
        accumulator value wins) — the standard partial-update semantic."""
        mf = PartialUpdateMergeFunction(
            key_arity=1, value_arity=2, nullables=[True, True])
        mf.reset()
        mf.add(_kv((1,), 1, RowKind.INSERT, ('a', 'x')))
        mf.add(_kv((1,), 2, RowKind.INSERT, (None, 'y')))
        result = mf.get_result()
        self.assertEqual(_result_value(result), ('a', 'y'))

    def test_nullables_length_mismatch_raises(self):
        with self.assertRaises(ValueError):
            PartialUpdateMergeFunction(
                key_arity=1, value_arity=2, nullables=[True])

    def test_no_nullables_arg_skips_check(self):
        """Backward-compat: callers that don't pass ``nullables`` get the
        previous behaviour (no NOT-NULL validation)."""
        mf = PartialUpdateMergeFunction(key_arity=1, value_arity=2)
        mf.reset()
        # Would have raised had we declared the second field NOT NULL.
        mf.add(_kv((1,), 1, RowKind.INSERT, ('a', None)))
        result = mf.get_result()
        self.assertEqual(_result_value(result), ('a', None))


if __name__ == '__main__':
    unittest.main()
