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

"""Tests for the in-memory SystemReadBuilder / Scan / Read pipeline.

These exercise the duck-typed surface so callers can reach for
``rb.with_filter / with_projection / with_limit / new_scan / new_read``
exactly as they would on a regular data table.
"""

import subprocess
import sys
import textwrap
import types
import unittest
from unittest.mock import patch

import pyarrow as pa

from pypaimon.common.identifier import Identifier
from pypaimon.schema.data_types import AtomicType, DataField, RowType
from pypaimon.table.system.system_table import SystemReadBuilder, SystemTable
from pypaimon.table.system.system_table_scan import SystemSplit, SystemTableScan
from pypaimon.table.system.system_table_read import SystemTableRead


_DUMMY_ROW_TYPE = RowType(False, [
    DataField(0, "c1", AtomicType("STRING", nullable=False)),
    DataField(1, "c2", AtomicType("BIGINT", nullable=False)),
])


class _DummySystemTable(SystemTable):
    """Returns a 3-row table for pipeline tests."""

    def system_table_name(self) -> str:
        return "dummy"

    def row_type(self) -> RowType:
        return _DUMMY_ROW_TYPE

    def _build_arrow_table(self):
        return pa.table({"c1": ["a", "b", "c"], "c2": [1, 2, 3]})


def _fake_base():
    from pypaimon.execution.python.file_store_table import PythonReadBuilder
    return types.SimpleNamespace(
        _read=PythonReadBuilder,
        identifier=Identifier.create("db", "t"),
        file_io=object(),
        location=lambda: "/tmp/db/t",
    )


class SystemReadPipelineTest(unittest.TestCase):

    def setUp(self):
        self.table = _DummySystemTable(_fake_base())

    def _splits_and_read(self, rb):
        return rb.new_read(), rb.new_scan().plan().splits()

    def test_system_iterator_preserves_map_pairs_and_nulls_across_chunks(self):
        from pypaimon.execution.native.read import builder as native
        from pypaimon.execution.python.file_store_table import PythonReadBuilder

        data = pa.table({"pairs": pa.array(
            [[("a", 1), ("a", 2)], None] * 300, type=pa.map_(pa.string(), pa.int64()))})
        read, splits = self._splits_and_read(self.table.new_read_builder())
        backends = [PythonReadBuilder]
        if sys.version_info >= (3, 10):
            import importlib.util
            if importlib.util.find_spec("pypaimon_rust") is not None:
                backends.append(native)
        for backend in backends:
            with self.subTest(backend=backend), patch.object(self.table.base_table, "_read", backend), \
                    patch.object(read, "to_arrow", return_value=data):
                self.assertEqual(data.to_pylist(), list(read.to_iterator(splits)))

    def test_new_read_builder_returns_system_read_builder(self):
        self.assertIsInstance(self.table.new_read_builder(), SystemReadBuilder)

    def test_scan_produces_single_metadata_task(self):
        rb = self.table.new_read_builder()
        splits = rb.new_scan().plan().splits()
        self.assertEqual(1, len(splits))
        self.assertIsInstance(splits[0], SystemSplit)
        self.assertEqual(1, splits[0].row_count)
        self.assertEqual([], splits[0].files)
        self.assertIsNone(splits[0].partition)
        self.assertEqual(-1, splits[0].bucket)

    def test_default_read_returns_full_arrow_table(self):
        rb = self.table.new_read_builder()
        read, splits = self._splits_and_read(rb)
        result = read.to_arrow(splits)
        self.assertEqual(["c1", "c2"], result.schema.names)
        self.assertEqual(3, result.num_rows)
        self.assertEqual(["a", "b", "c"], result.column("c1").to_pylist())
        self.assertEqual([1, 2, 3], result.column("c2").to_pylist())

    def test_with_projection_drops_columns(self):
        rb = self.table.new_read_builder().with_projection(["c1"])
        read, splits = self._splits_and_read(rb)
        result = read.to_arrow(splits)
        self.assertEqual(["c1"], result.schema.names)
        self.assertEqual(3, result.num_rows)

    def test_projection_silently_skips_unknown_columns(self):
        # Mirrors ReadBuilder.with_projection contract: unknown names
        # are dropped rather than failing eagerly.
        rb = self.table.new_read_builder().with_projection(["c2", "no_such"])
        read, splits = self._splits_and_read(rb)
        result = read.to_arrow(splits)
        self.assertEqual(["c2"], result.schema.names)

    def test_with_limit_truncates_rows(self):
        rb = self.table.new_read_builder().with_limit(1)
        read, splits = self._splits_and_read(rb)
        result = read.to_arrow(splits)
        self.assertEqual(1, result.num_rows)
        self.assertEqual("a", result.column("c1")[0].as_py())

    def test_filter_is_not_supported_yet(self):
        rb = self.table.new_read_builder().with_filter(object())
        read, splits = self._splits_and_read(rb)
        with self.assertRaises(NotImplementedError):
            read.to_arrow(splits)

    def test_to_pandas_returns_dataframe(self):
        rb = self.table.new_read_builder()
        read, splits = self._splits_and_read(rb)
        df = read.to_pandas(splits)
        self.assertEqual(3, len(df))
        self.assertEqual(["c1", "c2"], list(df.columns))

    def test_large_scalar_filters_use_safe_evaluation(self):
        for leaf_count in (256, 257, 1024):
            for combination in ('and', 'or'):
                with self.subTest(leaf_count=leaf_count, combination=combination):
                    rb = self.table.new_read_builder()
                    pb = rb.new_predicate_builder()
                    leaves = [pb.greater_than('c2', 0) if combination == 'and'
                              else pb.equal('c2', -i) for i in range(leaf_count - 1)]
                    leaves.append(pb.equal('c2', 2))
                    rb.with_filter(getattr(pb, combination + '_predicates')(leaves))
                    rb.with_projection(['c1'])
                    read, splits = self._splits_and_read(rb)
                    if leaf_count == 256:
                        guard = patch('pypaimon.execution.python.read.system.reader._filter_rows',
                                      side_effect=AssertionError('Safe filter left Arrow'))
                    else:
                        guard = patch('pypaimon.execution.python.read.system.reader.predicate_to_arrow',
                                      side_effect=AssertionError('Unsafe Arrow conversion'))
                    with guard:
                        self.assertEqual({'c1': ['b']}, read.to_arrow(splits).to_pydict())

    def test_incrementally_built_filters(self):
        for mixed in (False, True):
            with self.subTest(mixed=mixed):
                rb = self.table.new_read_builder()
                pb = rb.new_predicate_builder()
                predicate = pb.equal('c2', 2)
                for i in range(1023):
                    if mixed and i % 2:
                        predicate = pb.and_predicates([pb.is_not_null('c2'), predicate])
                    else:
                        predicate = pb.or_predicates([pb.equal('c2', 0), predicate])
                rb.with_filter(predicate).with_projection(['c1'])
                read, splits = self._splits_and_read(rb)
                self.assertEqual({'c1': ['b']}, read.to_arrow(splits).to_pydict())

    def test_large_nested_filter_preserves_numeric_comparisons(self):
        rb = self.table.new_read_builder()
        pb = rb.new_predicate_builder()
        alternatives = [pb.equal('c1', 'missing-' + str(i)) for i in range(254)]
        alternatives.extend([pb.equal('c1', 'a'), pb.equal('c1', 'b')])
        predicate = pb.and_predicates([
            pb.or_predicates(alternatives), pb.greater_than('c2', 1), pb.less_than('c2', 2 ** 63),
        ])
        rb.with_filter(predicate).with_projection(['c1'])
        read, splits = self._splits_and_read(rb)
        self.assertEqual({'c1': ['b']}, read.to_arrow(splits).to_pydict())

    def test_large_filter_precedes_projection_and_global_limit_for_all_outputs(self):
        rb = self.table.new_read_builder()
        pb = rb.new_predicate_builder()
        predicate = pb.and_predicates([pb.greater_than('c2', 1) for _ in range(257)])
        rb.with_filter(predicate).with_projection(['c1']).with_limit(1)
        splits = rb.new_scan().plan().splits()
        read = rb.new_read()
        self.assertEqual({'c1': ['b']}, read.to_arrow(splits).to_pydict())
        self.assertEqual({'c1': ['b']}, read.to_pandas(splits).to_dict('list'))
        self.assertEqual([{'c1': 'b'}], list(read.to_iterator(splits)))
        batches = list(read.to_record_batch_iterator(splits))
        self.assertEqual({'c1': ['b']}, pa.Table.from_batches(batches).to_pydict())

    def test_wide_integer_filter_uses_full_schema_before_projection(self):
        rb = self.table.new_read_builder()
        pb = rb.new_predicate_builder()
        predicate = pb.and_predicates([pb.equal('c1', 'a'), pb.less_than('c2', 2 ** 63)])
        rb.with_filter(predicate).with_projection(['c1'])
        read, splits = self._splits_and_read(rb)
        self.assertEqual({'c1': ['a']}, read.to_arrow(splits).to_pydict())

    def test_to_record_batch_iterator_yields_batches(self):
        rb = self.table.new_read_builder()
        read, splits = self._splits_and_read(rb)
        batches = list(read.to_record_batch_iterator(splits))
        self.assertEqual(3, sum(b.num_rows for b in batches))

    def test_to_iterator_yields_one_dict_per_row(self):
        rb = self.table.new_read_builder()
        read, splits = self._splits_and_read(rb)
        rows = list(read.to_iterator(splits))
        self.assertEqual(3, len(rows))
        self.assertEqual({"c1", "c2"}, set(rows[0].keys()))
        self.assertEqual("a", rows[0]["c1"])

    def test_read_type_reflects_current_projection(self):
        rb = self.table.new_read_builder()
        self.assertEqual(["c1", "c2"], [f.name for f in rb.read_type()])
        rb.with_projection(["c2"])
        self.assertEqual(["c2"], [f.name for f in rb.read_type()])

    def test_new_scan_returns_system_table_scan(self):
        rb = self.table.new_read_builder()
        self.assertIsInstance(rb.new_scan(), SystemTableScan)

    def test_new_read_returns_system_table_read(self):
        rb = self.table.new_read_builder()
        self.assertIsInstance(rb.new_read(), SystemTableRead)

    def test_python_system_read_loads_only_its_executor_on_demand(self):
        result = subprocess.run(
            [sys.executable, "-c", textwrap.dedent("""
                import importlib.abc
                import pickle
                import sys
                from types import SimpleNamespace

                class NoNativeBackend(importlib.abc.MetaPathFinder):
                    def find_spec(self, fullname, path=None, target=None):
                        if fullname.startswith((
                            'pypaimon.execution.native', 'pypaimon_rust',
                        )):
                            raise AssertionError('Unexpected execution backend: ' + fullname)

                sys.meta_path.insert(0, NoNativeBackend())
                import pyarrow as pa
                from pypaimon.common.predicate_builder import PredicateBuilder
                from pypaimon.schema.data_types import AtomicType, DataField, RowType
                from pypaimon.table.system.system_table_read import SystemTableRead
                from pypaimon.table.system.system_table_scan import SystemTableScan

                fields = [
                    DataField(0, 'name', AtomicType('STRING', nullable=False)),
                    DataField(1, 'id', AtomicType('BIGINT', nullable=False)),
                ]
                from pypaimon.execution.python.file_store_table import PythonReadBuilder
                table = SimpleNamespace(
                    base_table=SimpleNamespace(_read=PythonReadBuilder),
                    system_table_name=lambda: "dummy",
                    row_type=lambda: RowType(False, fields),
                    _build_arrow_table=lambda: pa.table({
                        'name': ['first', 'second', 'third'], 'id': [1, 2, 3],
                    }),
                )
                splits = pickle.loads(pickle.dumps(SystemTableScan().plan().splits()))
                predicate = PredicateBuilder(fields).greater_than('id', 1)
                reader = SystemTableRead(table, [fields[0]], predicate, 1)
                assert 'pypaimon.execution.python.read.system.reader' not in sys.modules
                assert reader.to_arrow(splits).to_pylist() == [{'name': 'second'}]
                assert list(reader.to_iterator(splits)) == [{'name': 'second'}]
                batches = list(reader.to_record_batch_iterator(splits))
                assert len(batches) == 1
                assert batches[0].to_pylist() == [{'name': 'second'}]
                assert reader.to_arrow([]).num_rows == 0
                assert 'pypaimon.execution.python.read.system.reader' in sys.modules
                assert 'pypaimon_rust' not in sys.modules
            """)],
            capture_output=True,
            text=True,
        )
        self.assertEqual(0, result.returncode, result.stderr)


if __name__ == "__main__":
    unittest.main()
