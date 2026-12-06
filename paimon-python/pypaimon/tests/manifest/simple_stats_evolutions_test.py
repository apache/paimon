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
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.manifest.simple_stats_evolutions import SimpleStatsEvolutions
from pypaimon.schema.data_types import DataField, AtomicType
from pypaimon.manifest.schema.simple_stats import SimpleStats
from pypaimon.table.row.generic_row import GenericRow


class SimpleStatsEvolutionsTest(unittest.TestCase):

    def _make_fields(self, field_defs):
        """Helper: field_defs is list of (id, name, type_str)."""
        return [DataField(fid, fname, AtomicType(ftype)) for fid, fname, ftype in field_defs]

    def _make_stats(self, fields, min_vals, max_vals, null_counts):
        """Helper: build SimpleStats from parallel lists."""
        df = [DataField(fid, fname, AtomicType(ftype)) for fid, fname, ftype in fields]
        return SimpleStats(GenericRow(min_vals, df), GenericRow(max_vals, df), null_counts)

    def test_same_schema_no_mapping(self):
        """When data schema == table schema, index_mapping should be None."""
        fields = self._make_fields([(0, 'a', 'INT'), (1, 'b', 'STRING')])
        schemas = {0: fields}
        evolutions = SimpleStatsEvolutions(lambda sid: schemas[sid], 0)
        evolution = evolutions.get_or_create(0)
        self.assertIsNone(evolution.index_mapping)

    def test_unsafe_cast_filters_keep_safe_conjuncts_and_preserve_or(self):
        source = self._make_fields([(0, 'old_name', 'BIGINT'), (1, 'id', 'INT')])
        target = self._make_fields([(1, 'id', 'INT'), (0, 'new_name', 'TINYINT')])
        schemas = {0: source, 1: target}
        evolutions = SimpleStatsEvolutions(lambda sid: schemas[sid], 1)
        narrowed = Predicate('equal', 1, 'new_name', [-128])
        unchanged = Predicate('equal', 0, 'id', [1])
        self.assertIsNone(evolutions.filter_unsafe_filter(0, narrowed))
        conjunction = Predicate('and', None, None, [narrowed, unchanged])
        self.assertEqual(evolutions.filter_unsafe_filter(0, conjunction), unchanged)
        disjunction = Predicate('or', None, None, [narrowed, unchanged])
        self.assertIsNone(evolutions.filter_unsafe_filter(0, disjunction))
        self.assertIs(evolutions.filter_unsafe_filter(1, narrowed), narrowed)

    def test_constant_filters_survive_schema_evolution(self):
        source = self._make_fields([(0, 'id', 'INT')])
        target = self._make_fields([(0, 'id', 'INT'), (1, 'extra', 'INT')])
        schemas = {0: source, 1: target}
        evolutions = SimpleStatsEvolutions(lambda sid: schemas[sid], 1)
        builder = PredicateBuilder(target)
        matching = builder.equal('id', 2)
        stats = self._make_stats([(0, 'id', 'INT')], [1], [3], [0])
        cases = [
            (builder.always_true(), True),
            (builder.always_false(), False),
            (builder.and_predicates([matching, builder.always_false()]), False),
            (builder.or_predicates([matching, builder.always_true()]), True),
            (Predicate('and', None, None, [matching, builder.always_false()]), False),
            (Predicate('or', None, None, [matching, builder.always_false()]), True),
        ]
        for schema_id in (0, 1):
            for predicate, expected in cases:
                with self.subTest(schema_id=schema_id, predicate=predicate):
                    filtered = evolutions.filter_unsafe_filter(schema_id, predicate)
                    self.assertIsNotNone(filtered)
                    self.assertIs(filtered.test_by_simple_stats(stats, 3), expected)

    def test_integer_widening_only_keeps_representable_literals(self):
        source = self._make_fields([(0, 'v', 'TINYINT')])
        target = self._make_fields([(0, 'v', 'BIGINT')])
        schemas = {0: source, 1: target}
        evolutions = SimpleStatsEvolutions(lambda sid: schemas[sid], 1)
        for value in (-128, 127):
            predicate = Predicate('equal', 0, 'v', [value])
            self.assertEqual(evolutions.filter_unsafe_filter(0, predicate), predicate)
        for value in (-129, 128):
            self.assertIsNone(evolutions.filter_unsafe_filter(0, Predicate('equal', 0, 'v', [value])))
        for method in ('in', 'notIn'):
            self.assertIsNone(evolutions.filter_unsafe_filter(0, Predicate(method, 0, 'v', [1, None])))
        predicate = Predicate('isNull', 0, 'v')
        self.assertEqual(evolutions.filter_unsafe_filter(0, predicate), predicate)

    def test_timestamp_precision_and_decimal_casts_disable_stats_filter(self):
        for old_type, new_type in [('TIMESTAMP(3)', 'TIMESTAMP(1)'),
                                   ('TIMESTAMP_LTZ(3)', 'TIMESTAMP_LTZ(1)'),
                                   ('DECIMAL(10,2)', 'DECIMAL(10,1)'),
                                   ('DOUBLE', 'INT')]:
            source = self._make_fields([(0, 'v', old_type)])
            target = self._make_fields([(0, 'v', new_type)])
            schemas = {0: source, 1: target}
            evolutions = SimpleStatsEvolutions(lambda sid: schemas[sid], 1)
            for method in ('equal', 'notEqual', 'isNull', 'isNotNull'):
                with self.subTest(old_type=old_type, new_type=new_type, method=method):
                    self.assertIsNone(evolutions.filter_unsafe_filter(0, Predicate(method, 0, 'v', [1])))

    def test_predicate_with_incomplete_projected_stats(self):
        fields = self._make_fields([(0, 'a', 'INT'), (1, 'b', 'INT')])
        evolution = SimpleStatsEvolutions(lambda _: fields, 0).get_or_create(0)
        predicate = Predicate(method='equal', index=1, field='b', literals=[15])

        for min_values, max_values in (([1], [10, 20]), ([1, 2], [10])):
            stats = SimpleStats(
                GenericRow(min_values, fields[:len(min_values)]),
                GenericRow(max_values, fields[:len(max_values)]),
                [0, 0],
            )
            evolved = evolution.evolution(stats, 10, ['a', 'b'])

            with self.subTest(min_values=min_values, max_values=max_values):
                self.assertTrue(predicate.test_by_simple_stats(evolved, 10))

    def test_added_column(self):
        """New column: mapping is -1, null_count = row_count."""
        data_fields = self._make_fields([(0, 'a', 'INT'), (1, 'b', 'INT')])
        table_fields = self._make_fields([(0, 'a', 'INT'), (1, 'b', 'INT'), (2, 'c', 'INT')])
        schemas = {0: data_fields, 1: table_fields}
        evolutions = SimpleStatsEvolutions(lambda sid: schemas[sid], 1)
        evolution = evolutions.get_or_create(0)

        self.assertEqual(evolution.index_mapping, [0, 1, -1])

        stats = self._make_stats([(0, 'a', 'INT'), (1, 'b', 'INT')],
                                 [1, 2], [10, 20], [0, 5])
        evolved = evolution.evolution(stats, row_count=500, stats_fields=None)
        self.assertIsNone(evolved.min_values.get_field(2))
        self.assertIsNone(evolved.max_values.get_field(2))
        self.assertEqual(evolved.null_counts, [0, 5, 500])

    def test_missing_null_counts_remain_unknown(self):
        fields = self._make_fields([(0, 'a', 'INT'), (1, 'b', 'INT')])
        schemas = {0: fields}
        evolution = SimpleStatsEvolutions(
            lambda sid: schemas[sid], 0).get_or_create(0)
        stats = SimpleStats(GenericRow([], []), GenericRow([], []), [])
        predicate = Predicate(method='isNull', index=0, field='a')

        for stats_fields in ([], ['a', 'b']):
            evolved = evolution.evolution(
                stats, row_count=100, stats_fields=stats_fields)
            with self.subTest(stats_fields=stats_fields):
                self.assertEqual(evolved.null_counts, [None, None])
                self.assertTrue(predicate.test_by_simple_stats(evolved, 100))

    def test_schema_evolution_preserves_unknown_null_counts(self):
        data_fields = self._make_fields([(0, 'a', 'INT')])
        table_fields = self._make_fields([(0, 'a', 'INT'), (1, 'b', 'INT')])
        schemas = {0: data_fields, 1: table_fields}
        evolution = SimpleStatsEvolutions(
            lambda sid: schemas[sid], 1).get_or_create(0)
        stats = SimpleStats(
            GenericRow([1], data_fields), GenericRow([10], data_fields), [])

        evolved = evolution.evolution(
            stats, row_count=100, stats_fields=None)

        self.assertEqual(evolved.null_counts, [None, 100])
        self.assertTrue(
            Predicate(method='isNull', index=0, field='a')
            .test_by_simple_stats(evolved, 100)
        )

    def test_dropped_column(self):
        """Dropped column is excluded from mapping."""
        data_fields = self._make_fields([(0, 'a', 'INT'), (1, 'b', 'STRING'), (2, 'c', 'BIGINT')])
        table_fields = self._make_fields([(0, 'a', 'INT'), (2, 'c', 'BIGINT')])
        schemas = {0: data_fields, 1: table_fields}
        evolutions = SimpleStatsEvolutions(lambda sid: schemas[sid], 1)
        evolution = evolutions.get_or_create(0)
        # a->0, c->2 (b dropped)
        self.assertEqual(evolution.index_mapping, [0, 2])

    def test_renamed_column(self):
        """Column rename: matched by field ID, not name."""
        data_fields = self._make_fields([(0, 'old_name', 'INT'), (1, 'b', 'INT')])
        table_fields = self._make_fields([(0, 'new_name', 'INT'), (1, 'b', 'INT')])
        schemas = {0: data_fields, 1: table_fields}
        evolutions = SimpleStatsEvolutions(lambda sid: schemas[sid], 1)
        evolution = evolutions.get_or_create(0)

        self.assertEqual(evolution.index_mapping, [0, 1])
        self.assertNotEqual(evolution.index_mapping[0], -1)  # not missing

        stats = self._make_stats([(0, 'old_name', 'INT'), (1, 'b', 'INT')],
                                 [10, 20], [100, 200], [0, 5])
        evolved = evolution.evolution(stats, row_count=1000, stats_fields=None)
        self.assertEqual(evolved.min_values.get_field(0), 10)
        self.assertEqual(evolved.min_values.get_field(1), 20)
        self.assertEqual(evolved.max_values.get_field(0), 100)
        self.assertEqual(evolved.max_values.get_field(1), 200)
        self.assertEqual(evolved.null_counts, [0, 5])

    def test_reordered_columns(self):
        """Column order differs between schemas, matched by field ID."""
        data_fields = self._make_fields([(0, 'a', 'INT'), (1, 'b', 'STRING'), (2, 'c', 'BIGINT')])
        table_fields = self._make_fields([(2, 'c', 'BIGINT'), (0, 'a', 'INT'), (1, 'b', 'STRING')])
        schemas = {0: data_fields, 1: table_fields}
        evolutions = SimpleStatsEvolutions(lambda sid: schemas[sid], 1)
        evolution = evolutions.get_or_create(0)
        self.assertEqual(evolution.index_mapping, [2, 0, 1])

    def test_caching(self):
        """Evolution objects are cached by schema ID."""
        fields = self._make_fields([(0, 'a', 'INT')])
        schemas = {0: fields, 1: fields}
        evolutions = SimpleStatsEvolutions(lambda sid: schemas[sid], 1)
        e1 = evolutions.get_or_create(0)
        e2 = evolutions.get_or_create(0)
        self.assertIs(e1, e2)

    def test_complex_evolution(self):
        """Reorder + add + drop + rename combined.

        Data schema (id=0): a(0), b(1), c(2), d(3)
        Table schema (id=1): cc(2), a(0), d(3), e(4, new), bb(1)

        Verifies index_mapping, min/max projection, and null count evolution.
        """
        data_fields = self._make_fields([
            (0, 'a', 'INT'), (1, 'b', 'INT'), (2, 'c', 'INT'), (3, 'd', 'INT')
        ])
        table_fields = self._make_fields([
            (2, 'cc', 'INT'), (0, 'a', 'INT'), (3, 'd', 'INT'), (4, 'e', 'INT'), (1, 'bb', 'INT')
        ])
        schemas = {0: data_fields, 1: table_fields}
        evolutions = SimpleStatsEvolutions(lambda sid: schemas[sid], 1)
        evolution = evolutions.get_or_create(0)

        # Mapping: cc(id=2)->2, a(id=0)->0, d(id=3)->3, e(id=4)->-1, bb(id=1)->1
        self.assertEqual(evolution.index_mapping, [2, 0, 3, -1, 1])

        stats = self._make_stats(
            [(0, 'a', 'INT'), (1, 'b', 'INT'), (2, 'c', 'INT'), (3, 'd', 'INT')],
            [10, 20, 30, 40], [100, 200, 300, 400], [1, 2, 3, 4])
        evolved = evolution.evolution(stats, row_count=1000, stats_fields=None)

        # min: cc->30, a->10, d->40, e->None, bb->20
        self.assertEqual(evolved.min_values.get_field(0), 30)
        self.assertEqual(evolved.min_values.get_field(1), 10)
        self.assertEqual(evolved.min_values.get_field(2), 40)
        self.assertIsNone(evolved.min_values.get_field(3))
        self.assertEqual(evolved.min_values.get_field(4), 20)

        # max: cc->300, a->100, d->400, e->None, bb->200
        self.assertEqual(evolved.max_values.get_field(0), 300)
        self.assertEqual(evolved.max_values.get_field(1), 100)
        self.assertEqual(evolved.max_values.get_field(2), 400)
        self.assertIsNone(evolved.max_values.get_field(3))
        self.assertEqual(evolved.max_values.get_field(4), 200)

        # null counts: cc->3, a->1, d->4, e->1000(row_count), bb->2
        self.assertEqual(evolved.null_counts, [3, 1, 4, 1000, 2])


if __name__ == '__main__':
    unittest.main()
