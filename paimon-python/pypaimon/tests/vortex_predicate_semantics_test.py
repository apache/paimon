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

import datetime
import os
import shutil
import sys
import tempfile
import unittest
from unittest import mock

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema

UTC = datetime.timezone.utc


@unittest.skipIf(sys.version_info < (3, 11), "vortex-data requires Python >= 3.11")
class VortexPredicateSemanticsTest(unittest.TestCase):
    """Filtered reads of Vortex tables preserve PyPaimon predicate semantics."""

    @classmethod
    def setUpClass(cls):
        cls.tempdir = tempfile.mkdtemp()
        catalog = CatalogFactory.create({'warehouse': os.path.join(cls.tempdir, 'warehouse')})
        catalog.create_database('default', True)

        pa_schema = pa.schema([
            ('id', pa.int32()),
            ('ltz', pa.timestamp('us', tz='UTC')),
            ('ts', pa.timestamp('us')),
            ('d', pa.float64()),
        ])
        data = pa.table({
            'id': [1, 2, 3, 4],
            'ltz': [datetime.datetime(2024, 1, day, tzinfo=UTC) for day in (1, 2, 3, 4)],
            'ts': [datetime.datetime(2024, 1, day) for day in (1, 2, 3, 4)],
            'd': [0.0, -0.0, float('nan'), 1.5],
        }, schema=pa_schema)
        table_name = 'default.semantics_vortex'
        schema = Schema.from_pyarrow_schema(pa_schema, options={'file.format': 'vortex'})
        catalog.create_table(table_name, schema, False)
        cls.table = catalog.get_table(table_name)
        write_builder = cls.table.new_batch_write_builder()
        table_write = write_builder.new_write()
        table_write.write_arrow(data)
        table_commit = write_builder.new_commit()
        table_commit.commit(table_write.prepare_commit())
        table_write.close()

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tempdir, ignore_errors=True)

    def _assert_rows(self, expected_ids, make_predicate):
        read_builder = self.table.new_read_builder()
        predicate = make_predicate(read_builder.new_predicate_builder())
        read_builder = read_builder.with_filter(predicate)
        result = read_builder.new_read().to_arrow(read_builder.new_scan().plan().splits())
        self.assertEqual(expected_ids, sorted(result.column('id').to_pylist()))

    def test_timestamp_ltz_filter_is_not_lost(self):
        # Vortex cannot convert a filter on a timestamp with a time zone. The scan then
        # reads every row, and the row filter after it must still apply the predicate.
        self._assert_rows([2], lambda pb: pb.equal('ltz', datetime.datetime(2024, 1, 2, tzinfo=UTC)))

    def test_timestamp_filter(self):
        self._assert_rows([2], lambda pb: pb.equal('ts', datetime.datetime(2024, 1, 2)))

    @pytest.mark.native_plan
    def test_native_vortex_predicate_on_unprojected_column(self):
        pytest.importorskip('pypaimon_rust')
        table = self.table.copy({
            'file.format': 'VoRtEx', 'scan.native-plan.enabled': 'true', 'read.native.enabled': 'true'})
        reader = table.new_read_builder()
        predicate = reader.new_predicate_builder().equal('ts', datetime.datetime(2024, 1, 2))
        reader.with_filter(predicate).with_projection(['id'])
        with mock.patch('pypaimon.read.read_dispatch._python_scan_execution',
                        side_effect=AssertionError('Python scan fallback')), \
                mock.patch('pypaimon.execution.native.read.table_read.NativeTableRead._fallback',
                           side_effect=AssertionError('Python Vortex read fallback')):
            plan = reader.new_scan().plan()
            result = reader.new_read().to_arrow(plan.splits())
        self.assertEqual({'id': [2]}, result.to_pydict())

    @pytest.mark.native_plan
    def test_vortex_projected_batch_size(self):
        pytest.importorskip('pypaimon_rust')
        table = self.table.copy({
            'read.batch-size': '2', 'scan.native-plan.enabled': 'true', 'read.native.enabled': 'true'})
        reader = table.new_read_builder().with_projection(['id'])
        splits = reader.new_scan().plan().splits()
        with mock.patch('pypaimon.execution.native.runtime.supports', return_value=False), \
                mock.patch('pypaimon.execution.native.read.table_read.native_read',
                           side_effect=AssertionError('RC2 would load the entire Vortex file')) as native, \
                reader.new_read().to_arrow_batch_reader(splits, parallelism=1) as batches:
            self.assertEqual([[1, 2], [3, 4]], [batch.column(0).to_pylist() for batch in batches])
        native.assert_not_called()

    @pytest.mark.python_read
    def test_float_filters_reach_vortex(self):
        from vortex.arrow.expression import arrow_to_vortex

        converted = []

        def convert(expression, schema):
            result = arrow_to_vortex(expression, schema)
            converted.append(result)
            return result

        with mock.patch('vortex.arrow.expression.arrow_to_vortex', convert):
            self._assert_rows([1, 2], lambda pb: pb.equal('d', -0.0))
            self._assert_rows([1, 2, 3, 4], lambda pb: pb.not_equal('d', float('nan')))
        self.assertEqual(len(converted), 2)

    @pytest.mark.python_read
    def test_signed_zero_keeps_paimon_equality(self):
        # PyArrow comparisons treat 0.0 and -0.0 as equal.
        self._assert_rows([1, 2], lambda pb: pb.equal('d', 0.0))
        self._assert_rows([1, 2, 4], lambda pb: pb.greater_or_equal('d', 0.0))
        self._assert_rows([1, 2], lambda pb: pb.less_or_equal('d', -0.0))
        # PyArrow set membership distinguishes the two zeros.
        self._assert_rows([1, 4], lambda pb: pb.is_in('d', [0.0, 1.5]))

    @pytest.mark.python_read
    def test_nan_follows_paimon_comparison_semantics(self):
        # Ordered comparisons exclude NaN. NaN compares unequal to every value, including itself.
        self._assert_rows([4], lambda pb: pb.greater_than('d', 1.0))
        self._assert_rows([4], lambda pb: pb.greater_or_equal('d', 1.5))
        self._assert_rows([1, 2], lambda pb: pb.less_than('d', 1.0))
        self._assert_rows([1, 2, 3], lambda pb: pb.not_equal('d', 1.5))
        self._assert_rows([1, 2, 3, 4], lambda pb: pb.not_equal('d', float('nan')))
        self._assert_rows([1, 2, 4], lambda pb: pb.between('d', -1.0, 2.0))


if __name__ == '__main__':
    unittest.main()
