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

import unittest

from pypaimon.common.predicate import Predicate
from pypaimon.utils.range import Range
from pypaimon.execution.python.utils.range_helper import RangeHelper
from pypaimon.execution.python.read.scanner.file_scanner import (_row_ranges_from_predicate)
from pypaimon.table.special_fields import SpecialFields


class RangeTest(unittest.TestCase):

    def test_range_groups_keep_input_order_and_separate_adjacent_files(self):
        helper = RangeHelper(lambda item: item[1])
        first = ('a', Range(5, 9))
        second = ('b', Range(0, 2))
        bridge = ('c', Range(2, 5))
        adjacent = ('d', Range(10, 12))
        groups = helper.merge_overlapping_ranges([adjacent, first, ('missing', None), second, bridge])
        assert groups == [[first, second, bridge], [adjacent]]
        assert not helper.are_all_ranges_same(groups[0])
        assert helper.are_all_ranges_same([first, ('e', Range(5, 9))])
        assert helper.merge_overlapping_ranges([]) == []

    def test_subtract_unsorted_overlapping_ranges(self):
        span = Range(2, 12)
        cuts = [Range(8, 9), Range(1, 3), Range(7, 8), Range(12, 14)]
        assert span.exclude(cuts) == [Range(4, 6), Range(10, 11)]
        assert span.exclude([Range(0, 15)]) == []

    def test_to_ranges(self):
        assert Range.to_ranges([]) == []
        assert Range.to_ranges([5]) == [Range(5, 5)]
        assert Range.to_ranges([1, 2, 3]) == [Range(1, 3)]
        assert Range.to_ranges([1, 3, 5]) == [
            Range(1, 1), Range(3, 3), Range(5, 5)
        ]
        assert Range.to_ranges([1, 1, 2]) == [Range(1, 2)]
        assert Range.to_ranges([5, 2, 1, 2, 5]) == [Range(1, 2), Range(5, 5)]

    def test_row_ranges_with_null_literals(self):
        row_id = SpecialFields.ROW_ID.name
        assert _row_ranges_from_predicate(Predicate('equal', 0, row_id, [None])) == []
        assert _row_ranges_from_predicate(Predicate('in', 0, row_id, [1, None, 2])) == [Range(1, 2)]
        assert _row_ranges_from_predicate(Predicate('in', 0, row_id, [None])) == []
        assert _row_ranges_from_predicate(Predicate('between', 0, row_id, [None, 2])) == []
        assert _row_ranges_from_predicate(Predicate('between', 0, row_id, [1, None])) == []

    def test_row_ranges_from_predicate(self):
        assert _row_ranges_from_predicate(None) is None

        pred_eq = Predicate('equal', 0, SpecialFields.ROW_ID.name, [5])
        assert _row_ranges_from_predicate(pred_eq) == [Range(5, 5)]

        pred_in = Predicate('in', 0, SpecialFields.ROW_ID.name, [10])
        assert _row_ranges_from_predicate(pred_in) == [Range(10, 10)]
        pred_in_multi = Predicate('in', 0, SpecialFields.ROW_ID.name, [1, 2, 3, 5, 6])
        assert _row_ranges_from_predicate(pred_in_multi) == [Range(1, 3), Range(5, 6)]
        pred_in_repeated = Predicate('in', 0, SpecialFields.ROW_ID.name, [5, 1, 2, 1, 3, 5, 6])
        assert _row_ranges_from_predicate(pred_in_repeated) == [Range(1, 3), Range(5, 6)]

        pred_between = Predicate('between', 0, SpecialFields.ROW_ID.name, [10, 20])
        result = _row_ranges_from_predicate(pred_between)
        assert result is not None and result == [Range(10, 20)]

        inverted = Predicate('between', 0, SpecialFields.ROW_ID.name, [2, 0])
        assert _row_ranges_from_predicate(inverted) == []
        assert _row_ranges_from_predicate(Predicate('or', None, None, [inverted, pred_eq])) == [Range(5, 5)]
        assert _row_ranges_from_predicate(Predicate('and', None, None, [inverted, pred_eq])) == []

        pred_other = Predicate('equal', 0, 'other_field', [5])
        assert _row_ranges_from_predicate(pred_other) is None

        pred_gt = Predicate('greaterThan', 0, SpecialFields.ROW_ID.name, [10])
        assert _row_ranges_from_predicate(pred_gt) is None

        assert _row_ranges_from_predicate(
            Predicate('equal', 0, SpecialFields.ROW_ID.name, [])
        ) == []
        assert _row_ranges_from_predicate(
            Predicate('in', 0, SpecialFields.ROW_ID.name, [])
        ) == []
        assert _row_ranges_from_predicate(
            Predicate('between', 0, SpecialFields.ROW_ID.name, [10])
        ) == []

        pred_eq5 = Predicate('equal', 0, SpecialFields.ROW_ID.name, [5])
        pred_between_1_10 = Predicate('between', 0, SpecialFields.ROW_ID.name, [1, 10])
        pred_and = Predicate('and', None, None, [pred_eq5, pred_between_1_10])
        assert _row_ranges_from_predicate(pred_and) == [Range(5, 5)]
        pred_eq3 = Predicate('equal', 0, SpecialFields.ROW_ID.name, [3])
        pred_and_no = Predicate('and', None, None, [pred_eq5, pred_eq3])
        assert _row_ranges_from_predicate(pred_and_no) == []

        pred_or = Predicate('or', None, None, [pred_eq5, pred_eq3])
        assert _row_ranges_from_predicate(pred_or) == [Range(3, 3), Range(5, 5)]
        pred_mixed_or = Predicate(
            'or', None, None, [pred_eq5, pred_other])
        assert _row_ranges_from_predicate(pred_mixed_or) is None
        pred_between_1_5 = Predicate('between', 0, SpecialFields.ROW_ID.name, [1, 5])
        pred_between_3_7 = Predicate('between', 0, SpecialFields.ROW_ID.name, [3, 7])
        pred_or_overlap = Predicate('or', None, None, [pred_between_1_5, pred_between_3_7])
        assert _row_ranges_from_predicate(pred_or_overlap) == [Range(1, 7)]


if __name__ == '__main__':
    unittest.main()
