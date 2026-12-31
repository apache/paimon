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

import importlib.util
import json
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

import pypaimon.multimodal as pm
from pypaimon.execution.python.read.search.vector_search_read import (
    BatchVectorSearchReadImpl,
    DataEvolutionVectorRead,
    _raw_search_metric,
)
from pypaimon.execution.python.filesystem.local_file_io import LocalFileIO
from pypaimon.tests.vector_search_filter_test import (
    _StubTable, _entry, _field, _install_raw_vector_read_builder)
from pypaimon.execution.python.read.search.vector_search_split import IndexVectorSearchSplit, RawVectorSearchSplit
from pypaimon.utils.range import Range
from pypaimon.tests.data_evolution_test_helpers import BatchModeMixin, DataEvolutionTestBase


def _scores(result):
    getter = result.score_getter()
    return {row_id: getter(row_id) for row_id in result.results()}


@pytest.mark.execution_defaults
@pytest.mark.parametrize('family', ['ivf-flat', 'lumina', 'lumina-vector-ann'])
@pytest.mark.parametrize('batch', [False, True])
def test_partition_pruning_keeps_metric_from_scan_snapshot(tmp_path, family, batch):
    from pypaimon import CatalogFactory
    from pypaimon.execution.python.globalindex.lumina.lumina_index_meta import LuminaIndexMeta
    from pypaimon.globalindex import GlobalIndexBuilder
    from pypaimon.tests.index import sorted_index_build_test as indexes
    from pypaimon.tests.search_task_execution_test import MapExecutor

    vindex = pytest.importorskip('paimon_vindex')
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': False})
    catalog.create_database('default', True)
    schema = pa.schema([('id', pa.int32()), ('pt', pa.int32()), ('embedding', pa.list_(pa.float32(), 2))])
    table = indexes._create(catalog, schema=schema, partitioned=True, options={'vector-index.search-mode': 'full'})
    indexes._append(table, [{'id': 0, 'pt': 0, 'embedding': [1., 0.]}], schema)
    messages = GlobalIndexBuilder(table, 'embedding', 'ivf-flat', options={
        'ivf-flat.nlist': '1', 'ivf-flat.distance.metric': 'cosine'}).build()
    if family != 'ivf-flat':
        # Only the serialized Lumina metadata is needed. The ANN payload must never be searched.
        for file in indexes._message_files(messages):
            file.index_type = family
            file.global_index_meta.index_meta = LuminaIndexMeta(
                {'distance.metric': 'cosine', 'index.dimension': '2'}).serialize()
    indexes._commit(table, messages)
    indexes._append(table, [
        {'id': 1, 'pt': 1, 'embedding': [0.2, 0.]},
        {'id': 2, 'pt': 1, 'embedding': [1., 0.2]},
    ], schema)
    predicate = table.new_read_builder().new_predicate_builder().equal('pt', 1)
    builder = (table.new_batch_vector_search_builder().with_query_vectors([[1., 0.]] * 2) if batch else
               table.new_vector_search_builder().with_query_vector([1., 0.]))
    builder = builder.with_vector_column('embedding').with_limit(1).with_filter(predicate)
    plan = builder.new_vector_search_scan().scan()
    split, = plan.splits()
    assert isinstance(split, RawVectorSearchSplit)
    assert split.index_type == family
    assert table.drop_global_index('embedding', family) == 1

    def run_tasks(tasks, ordered=False):
        for ordinal, task in enumerate(tasks):
            yield ordinal, task.execute()

    with patch.object(vindex.VectorIndexReader, 'optimize_for_search', side_effect=AssertionError('ANN search')):
        for executor in (None, MapExecutor(run_tasks)):
            if batch:
                results = builder.new_batch_vector_search_read().read_batch_plan(plan, executor)
            else:
                results = [builder.new_vector_search_read().read_plan(plan, executor)]
            # Both L2 and inner product would rank row 2 first.
            assert [_scores(result) for result in results] == [{1: 1.0}] * (2 if batch else 1)


@pytest.mark.parametrize("batch", [False, True])
@pytest.mark.parametrize("execution", ["local", "ray"])
@pytest.mark.parametrize("category, second_metric, expected, index_opens", [
    ("keep", "cosine", [{"id": 0}], 1),
    ("absent", "cosine", [], 0),
    ("raw", "cosine", [{"id": 2}], 2),
    pytest.param("raw", "l2", None, 2, id="raw-mixed-metrics"),
])
@pytest.mark.python_only
def test_filtered_ranges_preserve_raw_metric(
        tmp_path, monkeypatch, batch, execution, category, second_metric, expected, index_opens):
    vindex = pytest.importorskip("paimon_vindex")
    opened = []
    opened_in_tasks = []
    if execution == "ray":
        pytest.importorskip("ray")
        from pypaimon.ray.search_execution import RaySearchTaskExecutor

        # Execute the actual worker tasks in-process so FileIO opens are observable.
        def inline_map(executor, tasks, ordered=False):
            shared = {}
            for ordinal, task in enumerate(tasks):
                for dependency in task.dependencies:
                    if id(dependency) not in shared:
                        shared[id(dependency)] = dependency.execute()
                opens_before = len(opened)
                result = task.execute(*(shared[id(dep)] for dep in task.dependencies))
                opened_in_tasks.extend(opened[opens_before:])
                yield ordinal, result

        monkeypatch.setattr(RaySearchTaskExecutor, "map", inline_map)

    items = pm.connect(options={"warehouse": str(tmp_path)}).create_table(
        "items",
        schema=pa.schema({
            "id": pa.int32(), "category": pa.string(), "embedding": pa.list_(pa.float32(), 2),
        }),
        options={
            "global-index.row-count-per-shard": "1",
            "vector-index.search-mode": "full",
        },
    )
    for row, metric in (
        ({"id": 0, "category": "keep", "embedding": [1.0, 0.0]}, "cosine"),
        ({"id": 1, "category": "skip", "embedding": [0.0, 1.0]}, second_metric),
    ):
        items.add([row])
        assert items.create_index("embedding", "ivf-flat", options={
            "ivf-flat.nlist": "1", "ivf-flat.distance.metric": metric,
        }) == 1
    items.add([
        # Cosine prefers id=2. L2 and inner product both prefer id=3.
        {"id": 2, "category": "raw", "embedding": [0.2, 0.0]},
        {"id": 3, "category": "raw", "embedding": [1.0, 0.2]},
    ])
    items.create_index("category", "btree")

    open_stream = LocalFileIO.new_input_stream

    def trace_open(file_io, path):
        if "vector-ivf-flat-global-index-" in str(path):
            opened.append(path)
        return open_stream(file_io, path)

    pre_filter = "category = '%s'" % category
    vector = [1.0, 0.0]
    monkeypatch.setattr(LocalFileIO, "new_input_stream", trace_open)
    with patch.object(vindex.VectorIndexReader, "optimize_for_search", autospec=True,
                      side_effect=vindex.VectorIndexReader.optimize_for_search) as optimize:
        query = (items.search_vectors([vector, vector], pre_filter=pre_filter)
                 if batch else items.search(vector, pre_filter=pre_filter))
        query = query.limit(1).select("id")
        if expected is None:
            with pytest.raises(ValueError, match="Cannot merge vector indexes with different metrics"):
                query.to_list(execution=execution)
        else:
            result = query.to_list(execution=execution)
            assert result == ([expected, expected] if batch else expected)

    assert optimize.call_count == (1 if category == "keep" else 0)
    assert len(opened) == index_opens
    if execution == "ray":
        assert opened == opened_in_tasks


@unittest.skipUnless(importlib.util.find_spec("paimon_vindex"), "paimon-vindex is not installed")
class VectorMetricTest(BatchModeMixin, DataEvolutionTestBase, unittest.TestCase):
    pa_schema = pa.schema([('embedding', pa.list_(pa.float32()))])
    table_options = {
        'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
        'global-index.enabled': 'true', 'bucket': '-1', 'file.format': 'parquet',
        'vector-index.search-mode': 'full',
    }

    def _append(self, table, vectors):
        self._write_arrow(table, pa.table({'embedding': vectors}, schema=self.pa_schema))

    def _build(self, table, metric=None):
        options = {'ivf-flat.dimension': '2', 'ivf-flat.nlist': '1'}
        if metric is not None:
            options['ivf-flat.distance.metric'] = metric
        self.assertEqual(1, table.create_global_index('embedding', index_type='ivf-flat', options=options))

    def _builder(self, table, batch=False):
        if batch:
            builder = table.new_batch_vector_search_builder().with_query_vectors([[1, 0], [1, 0]])
        else:
            builder = table.new_vector_search_builder().with_query_vector([1, 0])
        return builder.with_vector_column('embedding').with_limit(2).with_option('ivf.nprobe', '1')

    def _execute(self, builder, batch):
        return builder.execute_batch_local() if batch else [builder.execute_local()]

    def test_mixed_search_uses_persisted_metric(self):
        for metric, expected in ((None, {0: 2.0, 1: 3.0}),
                                 ('inner_product', {0: 2.0, 1: 3.0}),
                                 ('cosine', {0: 1.0, 1: 1.0}),
                                 ('l2', {0: 0.5, 1: 0.2})):
            with self.subTest(metric=metric):
                table = self._create_table()
                self._append(table, [[2, 0]])
                self._build(table, metric)
                self._append(table, [[3, 0]])
                for batch in (False, True):
                    for result in self._execute(self._builder(table, batch), batch):
                        actual = _scores(result)
                        self.assertEqual(set(expected), set(actual))
                        for row_id, score in expected.items():
                            self.assertAlmostEqual(score, actual[row_id], places=6)

    def test_refinement_uses_persisted_metric(self):
        for metric, expected in ((None, {1: 3.0}), ('cosine', {0: 1.0}), ('l2', {0: 0.5})):
            with self.subTest(metric=metric):
                table = self._create_table()
                self._append(table, [[2, 0], [3, 0]])
                self._build(table, metric)
                for batch in (False, True):
                    builder = self._builder(table, batch).with_limit(1).with_option('ivf.refine_factor', '2')
                    for result in self._execute(builder, batch):
                        self.assertEqual(expected, _scores(result))

    def test_persisted_metric_overrides_changed_table_options(self):
        table = self._create_table()
        self._append(table, [[2, 0]])
        self._build(table)
        self._append(table, [[3, 0]])
        changed = table.copy({'fields.embedding.distance.metric': 'l2'})
        for batch in (False, True):
            for result in self._execute(self._builder(changed, batch), batch):
                self.assertEqual({0: 2.0, 1: 3.0}, _scores(result))

    def test_incompatible_query_metric_is_rejected(self):
        table = self._create_table()
        self._append(table, [[2, 0]])
        self._build(table)
        for batch in (False, True):
            builder = self._builder(table, batch).with_option('metric', 'l2')
            with self.assertRaisesRegex(ValueError, "(?i)Query vector metric .*l2.*index metric .*inner_?product"):
                self._execute(builder, batch)

    def test_incompatible_shard_metrics_are_rejected(self):
        table = self._create_table()
        self._append(table, [[2, 0]])
        self._build(table)
        self._append(table, [[3, 0]])
        self._build(table, 'cosine')
        for batch in (False, True):
            with self.assertRaisesRegex(ValueError, 'Cannot merge vector indexes with different metrics'):
                self._execute(self._builder(table, batch), batch)

    def test_default_metric_is_consistent_before_and_after_build(self):
        table = self._create_table()
        self._append(table, [[2, 0], [3, 0]])
        for indexed in (False, True):
            if indexed:
                self._build(table)
            for batch in (False, True):
                builder = (self._builder(table, batch)
                           .with_option('global-index.ivf-flat.index-columns', 'embedding').with_limit(1))
                for result in self._execute(builder, batch):
                    self.assertEqual({1: 3.0}, _scores(result))


class VectorMetricResolutionTest(unittest.TestCase):
    def setUp(self):
        self.column = _field(1, 'embedding', 'FLOAT')
        self.table = _StubTable(fields=[self.column], entries=[])
        self.table.table_schema.options = {}

    def _reader(self, options=None, batch=False):
        kwargs = dict(table=self.table, vector_column=self.column, limit=1, options=options)
        if batch:
            return BatchVectorSearchReadImpl(query_vectors=[[1.0]], **kwargs)
        return DataEvolutionVectorRead(query_vector=[1.0], **kwargs)

    def test_query_metric_aliases_are_validated(self):
        for key in ('fields.embedding.pk-vector.distance.metric',
                    'fields.embedding.distance.metric', 'fields.embedding.metric',
                    'ivf-flat.distance.metric', 'ivf-flat.metric', 'distance.metric', 'metric'):
            with self.subTest(key=key):
                native = Mock(spec=['vector_metric'])
                native.vector_metric.return_value = 'inner_product'
                reader = self._reader({key: 'inner-product'})
                reader._record_index_metric(native, 'ivf-flat')
                self.assertEqual('inner_product', reader._search_metric('ivf-flat'))
                reader = self._reader({key: 'l2'})
                with self.assertRaisesRegex(ValueError, 'does not match index metric'):
                    reader._record_index_metric(native, 'ivf-flat')

    def test_other_columns_do_not_override_persisted_metric(self):
        reader = self._reader({'fields.other.metric': 'l2'})
        native = Mock(spec=['vector_metric'])
        native.vector_metric.return_value = 'cosine'
        reader._record_index_metric(native, 'ivf-flat')
        self.assertEqual('cosine', reader._search_metric('ivf-flat'))
        self.assertEqual('inner_product', _raw_search_metric(
            self.table, self.column, {'fields.other.metric': 'l2'}, 'ivf-flat'))

    def test_raw_only_defaults_match_index_writers(self):
        for kind in ('ivf-flat', 'ivf-pq', 'ivf-sq', 'ivf-rq', 'diskann', 'lumina', 'lumina-vector-ann'):
            self.assertEqual('inner_product', _raw_search_metric(self.table, self.column, {}, kind))
            self.assertEqual('cosine', _raw_search_metric(
                self.table, self.column, {'metric': 'cosine'}, kind))
        self.assertEqual('l2', _raw_search_metric(self.table, self.column, {}))

    def test_shared_field_metric_is_used_by_raw_and_indexed_search(self):
        options = {'global-index.ivf-flat.index-columns': 'embedding',
                   'ivf-flat.distance.metric': 'l2',
                   'fields.embedding.index-options': '{"distance.metric":"cosine"}'}
        self.assertEqual('cosine', _raw_search_metric(self.table, self.column, options, 'ivf-flat'))
        native = Mock(spec=['vector_metric'])
        native.vector_metric.return_value = 'cosine'
        reader = self._reader(options)
        reader._record_index_metric(native, 'ivf-flat')
        self.assertEqual('cosine', reader._search_metric('ivf-flat'))
        native.vector_metric.return_value = 'inner_product'
        with self.assertRaisesRegex(ValueError, 'does not match index metric'):
            self._reader(options)._record_index_metric(native, 'ivf-flat')

    def test_legacy_field_json_metric_reaches_raw_single_and_batch_search(self):
        _install_raw_vector_read_builder(self.table, 'embedding', {0: [2.0], 1: [3.0]})
        split = RawVectorSearchSplit([Range(0, 1)], [], 'ivf-flat')
        for key in ('metric', 'distance.metric', 'fields.embedding.metric'):
            for scope in ('table', 'query'):
                for batch in (False, True):
                    with self.subTest(key=key, scope=scope, batch=batch):
                        options = {'pk-vector.index.columns': 'embedding',
                                   'fields.embedding.pk-vector.index.type': 'ivf-flat',
                                   'fields.embedding.pk-vector.index.options': json.dumps({key: 'COSINE'})}
                        self.table.options.to_map().clear()
                        if scope == 'table':
                            self.table.options.to_map().update(options)
                        reader = self._reader(options if scope == 'query' else {}, batch)
                        results = reader.read_batch([split]) if batch else [reader.read([split])]
                        self.assertEqual([{0: 1.0}], [_scores(result) for result in results])

    def test_legacy_field_json_query_metric_is_validated_against_index_metadata(self):
        options = {'fields.embedding.pk-vector.index.options': '{"metric":"cosine"}'}
        native = Mock(spec=['vector_metric'])
        native.vector_metric.return_value = 'cosine'
        reader = self._reader(options)
        reader._record_index_metric(native, 'ivf-flat')
        self.assertEqual('cosine', reader._search_metric('ivf-flat'))
        native.vector_metric.return_value = 'inner_product'
        with self.assertRaisesRegex(ValueError, 'does not match index metric'):
            self._reader(options)._record_index_metric(native, 'ivf-flat')

    def test_primary_key_uncovered_rows_use_legacy_field_json_metric(self):
        from pypaimon.execution.python.read.search.primary_key_vector_read import PrimaryKeyVectorRead
        from pypaimon.table.row.generic_row import GenericRow

        self.table.options.to_map().update({
            'pk-vector.index.columns': 'embedding',
            'fields.embedding.pk-vector.index.type': 'ivf-flat',
            'fields.embedding.pk-vector.index.options': '{"metric":"cosine"}',
        })
        read_builder = Mock()
        read_builder.with_projection.return_value = read_builder
        read_builder.new_read.return_value.to_arrow.return_value = pa.table({'embedding': [[2.0], [3.0]]})
        self.table.new_read_builder = lambda: read_builder
        data_file = SimpleNamespace(file_name='raw.parquet', row_count=2)
        data_split = SimpleNamespace(files=[data_file], partition=GenericRow([], []), bucket=0,
                                     data_deletion_files=None)
        split = SimpleNamespace(uncovered_data_files=['raw.parquet'], data_split=data_split, row_ranges_by_file={})
        plan = SimpleNamespace(splits=lambda: [split])
        reader = PrimaryKeyVectorRead(self.table, 1, self.column, [1.0])
        candidates = list(reader._raw_candidates(plan))
        self.assertEqual([(0, 1.0), (1, 1.0)], [(row.row_position, row.score) for row in candidates])

    def test_unrelated_field_options_do_not_override_persisted_metric(self):
        native = Mock(spec=['vector_metric'])
        native.vector_metric.return_value = 'cosine'
        reader = self._reader({'fields.embedding.index-options': '{"nlist":64}'})
        reader._record_index_metric(native, 'ivf-flat')
        self.assertEqual('cosine', reader._search_metric('ivf-flat'))

    def test_known_families_ignore_other_columns_metric(self):
        for kind in ('ivf-flat', 'lumina', 'lumina-vector-ann'):
            with self.subTest(index_type=kind):
                self.table.options.to_map()['fields.other.metric'] = 'l2'
                self.assertEqual('inner_product', _raw_search_metric(
                    self.table, self.column, {'fields.other.metric': 'cosine'}, kind))
                self.assertEqual('cosine', _raw_search_metric(
                    self.table, self.column, {kind + '.distance.metric': 'cosine'}, kind))
                self.assertEqual('l2', _raw_search_metric(
                    self.table, self.column, {'fields.embedding.distance.metric': 'l2'}, kind))

    def test_reader_closes_on_metadata_and_metric_errors(self):
        entry = _entry(None, field_id=1, index_type='ivf-flat', file_name='vectors.index',
                       row_range_start=0, row_range_end=1)
        for failure in ('metadata', 'query', 'shard', 'interrupt'):
            with self.subTest(failure=failure):
                native = Mock(spec=['vector_metric', 'close'])
                native.vector_metric.return_value = 'inner_product'
                reader = self._reader({'metric': 'l2'} if failure == 'query' else {})
                if failure == 'metadata':
                    native.vector_metric.side_effect = RuntimeError('invalid index metadata')
                if failure == 'interrupt':
                    native.vector_metric.side_effect = KeyboardInterrupt()
                if failure == 'shard':
                    previous = Mock(spec=['vector_metric'])
                    previous.vector_metric.return_value = 'cosine'
                    reader._record_index_metric(previous, 'ivf-flat')
                with patch('pypaimon.execution.python.read.search.vector_search_read._create_vector_reader',
                           return_value=native):
                    with self.assertRaises((RuntimeError, ValueError, KeyboardInterrupt)):
                        reader._open_offset_reader([entry.index_file], 0, 1)
                native.close.assert_called_once_with()

    def test_metric_only_reader_closes_on_query_metric_mismatch(self):
        entry = _entry(None, field_id=1, index_type='ivf-pq', file_name='vectors.index',
                       row_range_start=0, row_range_end=1)
        split = IndexVectorSearchSplit(0, 1, [entry.index_file])
        self.table.file_io = Mock()
        sdk = Mock()
        native = sdk.VectorIndexReader.return_value
        native.metadata.return_value.metric = 'cosine'

        with patch.dict('sys.modules', {'paimon_vindex': sdk}):
            with self.assertRaisesRegex(ValueError, 'does not match index metric'):
                self._reader({'metric': 'l2'})._load_index_metric(split)

        native.optimize_for_search.assert_not_called()
        native.close.assert_called_once_with()
        self.table.file_io.new_input_stream.return_value.close.assert_called_once_with()

    def test_filtered_lumina_search_uses_persisted_l2_without_opening_the_index(self):
        _install_raw_vector_read_builder(self.table, 'embedding', {0: [1.0], 1: [3.0]})
        self.table.file_io = Mock()
        for kind in ('lumina', 'lumina-vector-ann'):
            entry = _entry(None, 1, kind, 'vectors.index', 0, 1)
            entry.index_file.global_index_meta.index_meta = b'{"index.dimension":"1","distance.metric":"l2"}'
            split = IndexVectorSearchSplit(0, 1, [entry.index_file])
            for batch in (False, True):
                with self.subTest(kind=kind, batch=batch):
                    reader = self._reader(batch=batch)
                    reader._filter = Mock()
                    with patch.object(reader, '_scalar_index_result', return_value=None):
                        results = reader.read_batch([split]) if batch else [reader.read([split])]
                    self.assertEqual([[0]], [list(result.results()) for result in results])
        self.table.file_io.new_input_stream.assert_not_called()

    def test_lumina_open_closes_stream_on_interrupt(self):
        from pypaimon.globalindex.global_index_meta import GlobalIndexIOMeta
        from pypaimon.execution.python.globalindex.lumina.lumina_vector_global_index_reader import (
            LuminaVectorGlobalIndexReader)

        stream, native, file_io = Mock(), Mock(), Mock()
        file_io.new_input_stream.return_value = stream
        native.open_stream.side_effect = KeyboardInterrupt()
        meta = GlobalIndexIOMeta(
            file_name='vectors.index', file_size=1,
            metadata=b'{"index.dimension":"1","distance.metric":"l2"}')
        with patch.dict('sys.modules', {'lumina_data': Mock(LuminaSearcher=Mock(return_value=native))}):
            with self.assertRaises(KeyboardInterrupt):
                with LuminaVectorGlobalIndexReader(file_io, '/index', [meta]) as reader:
                    reader._ensure_loaded()
        stream.close.assert_called_once_with()
        native.close.assert_called_once_with()

    def test_metric_does_not_leak_between_read_calls(self):
        _install_raw_vector_read_builder(self.table, 'embedding', {0: [2.0], 1: [3.0]})
        split = RawVectorSearchSplit([Range(0, 1)], [], 'ivf-flat')
        for batch in (False, True):
            reader = self._reader(batch=batch)
            native = Mock(spec=['vector_metric'])
            native.vector_metric.return_value = 'l2'
            reader._record_index_metric(native, 'ivf-flat')
            results = reader.read_batch([split]) if batch else [reader.read([split])]
            self.assertEqual([{1: 3.0}], [_scores(r) for r in results])


if __name__ == '__main__':
    unittest.main()
