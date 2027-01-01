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

import json
import unittest
from contextlib import closing
from datetime import date, datetime
from decimal import Decimal
import os
import struct
import sys
import threading
import time
import types
import tempfile
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon.execution.python.manifest.index_manifest_file import IndexManifestFile
from pypaimon.tests.commit_utils import python_messages
from pypaimon.tests.table_utils import schema_file_path
from pypaimon.execution.python.common import table_options as py_options
from pypaimon.common.options import CoreOptions
from pypaimon import CatalogFactory
from pypaimon.execution.python.common.external_path_provider import IndexPathProvider
from pypaimon.execution.python.read.arrow_batch_reader import _ClosableArrowBatchReader
from pypaimon.execution.python.read.table_read import PythonTableRead
from pypaimon.execution.python.globalindex.build_plan import (
    filter_non_indexable_splits as _filter_non_indexable_splits,
    split_by_global_index_shard as _split_by_global_index_shard,
    split_one_by_contiguous_row_range as _split_one_by_contiguous_row_range,
)
from pypaimon import Schema
from pypaimon.common.json_util import JSON
from pypaimon.execution.python.globalindex.bitmap.bitmap_index_writer import BITMAP_IDENTIFIER
from pypaimon.globalindex.create_global_index import GlobalIndexBuilder
from pypaimon.execution.python.globalindex.create_global_index import PythonGlobalIndexBuilder, _IndexBuildContext
from pypaimon.execution.python.globalindex.btree.btree_file_footer import BTreeFileFooter
from pypaimon.execution.python.globalindex.btree.btree_index_writer import BTREE_IDENTIFIER
from pypaimon.execution.python.globalindex.key_serializer import create_serializer
from pypaimon.execution.python.globalindex.full_text_options import NativeFullTextIndexOptions
from pypaimon.globalindex.index_types import FULL_TEXT_IDENTIFIER
from pypaimon.globalindex.global_index_meta import GlobalIndexMeta
from pypaimon.globalindex.sorted_index_file_meta import SortedIndexFileMeta
from pypaimon.execution.python.write.native_full_text_index_writer import NativeFullTextIndexWriter
from pypaimon.execution.python.globalindex.vindex.vindex_vector_index_writer import (
    VindexVectorIndexWriter,
    _iter_training_batches,
    native_options,
    train_sample_ratio,
)
from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import DataEvolutionGlobalIndexScanner
from pypaimon.index.index_file_meta import IndexFileMeta
from pypaimon.execution.python.manifest.index_manifest_entry import IndexManifestEntry
from pypaimon.schema.data_types import ArrayType, AtomicType, RowType
from pypaimon.tests.data_evolution_test_helpers import (
    BatchModeMixin,
    DataEvolutionTestBase,
)
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.utils.range import Range
from pypaimon.execution.common.commit_message import CommitMessage


@pytest.mark.execution_defaults
@pytest.mark.parametrize('kind,execution', [('full-text', 'local'), ('ivf-flat', 'local'), ('ivf-flat', 'ray')])
def test_python_index_commit_rejects_an_update_to_the_planned_column(tmp_path, monkeypatch, kind, execution):
    from pypaimon.tests.index import sorted_index_build_test as indexes
    from pypaimon.tests.integrations.ray_index_build_test import _Ray

    vector = kind == 'ivf-flat'
    pytest.importorskip('paimon_vindex' if vector else 'paimon_ftindex')
    if execution == 'ray':
        monkeypatch.setitem(sys.modules, 'ray', _Ray())
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': False})
    catalog.create_database('default', True)
    dtype = pa.list_(pa.float32()) if vector else pa.string()
    schema = pa.schema([('id', pa.int32()), ('value', dtype)])
    table = indexes._create(catalog, schema=schema)
    values = [[1., 0.], [0., 1.], [1., 1.]] if vector else ['dog', 'house', 'car']
    indexes._append(table, [dict(id=i, value=v) for i, v in enumerate(values)], schema)
    options = {'ivf-flat.dimension': '2', 'ivf-flat.nlist': '1'} if vector else {}
    messages = GlobalIndexBuilder(table, 'value', kind, options=options).build(execution=execution)
    assert messages
    indexes._assert_index_source(indexes._message_files(messages), table.latest_snapshot().id, table.table_schema.id)
    builder = table.new_batch_write_builder()
    update = pa.table({'_ROW_ID': [0], 'value': pa.array([[-1., 0.]] if vector else ['animal'], type=dtype)})
    with closing(builder.new_commit()) as commit:
        commit.commit(builder.new_update().update_by_arrow_with_row_id(update))
    before = table.latest_snapshot().id
    with closing(table.new_batch_write_builder().new_commit()) as commit:
        with pytest.raises(RuntimeError, match='Global index source conflict'):
            commit.commit(messages)
    assert table.latest_snapshot().id == before
    assert not IndexManifestFile(table).read_snapshot(table.latest_snapshot())


@pytest.mark.execution_defaults
@pytest.mark.parametrize('execution', ['local', 'ray'])
def test_python_shards_use_the_same_plan_after_an_append(tmp_path, monkeypatch, execution):
    from pypaimon.execution.python.read.table_scan import PythonTableScan as TableScan
    from pypaimon.tests.index import sorted_index_build_test as indexes
    from pypaimon.tests.integrations.ray_index_build_test import _Ray

    pytest.importorskip('paimon_vindex')
    if execution == 'ray':
        monkeypatch.setitem(sys.modules, 'ray', _Ray())
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': False})
    catalog.create_database('default', True)
    schema = pa.schema([('id', pa.int32()), ('value', pa.list_(pa.float32()))])
    table = indexes._create(catalog, schema=schema)
    rows = [dict(id=i, value=[float(i), 1.]) for i in range(4)]
    indexes._append(table, rows, schema)
    plan = table.new_read_builder().new_scan().plan(all_files=True)
    indexes._append(table, rows, schema)
    options = {'ivf-flat.dimension': '2', 'ivf-flat.nlist': '1', 'global-index.row-count-per-shard': '2',
               'global-index.build.parallelism': '2'}
    with patch.object(TableScan, 'plan', return_value=plan) as plan_scan:
        messages = GlobalIndexBuilder(table, 'value', 'ivf-flat', options=options).build(execution=execution)
    plan_scan.assert_called_once_with(all_files=True)
    files = indexes._message_files(messages)
    indexes._assert_index_source(files, plan.snapshot_id, table.table_schema.id)
    assert [(f.global_index_meta.row_range_start, f.global_index_meta.row_range_end)
            for f in files] == [(0, 1), (2, 3)]


@pytest.mark.execution_defaults
@pytest.mark.parametrize('kind', ['bitmap', 'btree'])
def test_python_skips_legacy_timestamp_keys_truncated_to_microseconds(tmp_path, kind):
    from pypaimon.execution.python.globalindex.key_serializer import TimestampSerializer
    from pypaimon.execution.python.index.data_evolution_index_source_meta import DataEvolutionIndexSourceMeta
    from pypaimon.tests.index import sorted_index_build_test as indexes

    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': False})
    catalog.create_database('default', True)
    schema = pa.schema([('id', pa.int32()), ('value', pa.timestamp('ns'))])
    table = indexes._create(catalog, schema=schema)
    values = pa.array([255000000, 255000001], type=pa.timestamp('ns')).to_pylist()
    indexes._append(table, [dict(id=i, value=v) for i, v in enumerate(values)], schema)
    # Old Python builds stored both keys at microsecond precision and only
    # recorded the scan snapshot in the manifest.
    with patch.object(TimestampSerializer, 'serialize', TimestampSerializer(6).serialize):
        messages = GlobalIndexBuilder(table, 'value', kind).build()
    for file in indexes._message_files(messages):
        file.global_index_meta.source_meta = DataEvolutionIndexSourceMeta(1).serialize()
    indexes._commit(table, messages)
    p = table.new_read_builder().new_predicate_builder()
    assert indexes._ids(table, p.equal('value', values[1])) == [1]
    assert indexes._ids(table, p.less_than('value', values[1])) == [0]


@pytest.mark.execution_defaults
def test_python_build_requires_the_planned_snapshot_for_nonempty_splits(tmp_path):
    from pypaimon.execution.python.read.table_scan import PythonTableScan as TableScan
    from pypaimon.table.source.plan import SplitPlan
    from pypaimon.tests.index import sorted_index_build_test as indexes

    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': False})
    catalog.create_database('default', True)
    table = indexes._create(catalog)
    indexes._append(table, indexes.ROWS)
    splits = table.new_read_builder().new_scan().plan(all_files=True).splits()
    builder = GlobalIndexBuilder(table, 'name', 'bitmap')
    with patch.object(TableScan, 'plan', return_value=SplitPlan([])):
        assert builder.build() == []
    for snapshot_id in (None, 999):
        with patch.object(TableScan, 'plan', return_value=SplitPlan(splits, snapshot_id)):
            with pytest.raises(RuntimeError, match='snapshot'):
                builder.build()
    assert not indexes._files(table)


class _FakeFile:

    def __init__(self, file_name, first_row_id, row_count, schema_id=0):
        self.file_name = file_name
        self.first_row_id = first_row_id
        self.row_count = row_count
        self.schema_id = schema_id

    def row_id_range(self):
        if self.first_row_id is None:
            return None
        return Range(self.first_row_id,
                     self.first_row_id + self.row_count - 1)


class _FakeSplit:

    def __init__(self, files):
        self.files = files
        self.partition = GenericRow([], [])
        self.bucket = 0
        self.raw_convertible = False


class _FakeVectorIndexTraining:

    def __init__(self, options, data):
        self.options = dict(options)
        self.trained = data.tolist()
        self.closed = False

    def close(self):
        self.closed = True


class _FakeVectorIndexTrainer:

    def __init__(self, options):
        self.options = options
        self.batches = []

    @classmethod
    def create(cls, options):
        return cls(options)

    def add_training_vectors(self, data):
        self.batches.append(data.copy())

    def finish_training(self):
        import numpy as np
        return _FakeVectorIndexTraining(self.options, np.concatenate(self.batches))

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass


class _FakeVectorIndexWriter:
    instances = []

    def __init__(self, training):
        self.options = dict(training.options)
        self.trained = training.trained
        self.added_ids = None
        self.added_vectors = None
        self.closed = False
        _FakeVectorIndexWriter.instances.append(self)

    def add_vectors(self, ids, data):
        self.added_ids = ids.tolist()
        self.added_vectors = data.tolist()

    def write(self, file):
        file.write(b"fake-vindex")

    def close(self):
        self.closed = True

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False


class _FakeFullTextForBuild(types.SimpleNamespace):

    def __init__(self):
        super().__init__()
        self.writers = []
        parent = self

        class FullTextIndexWriter:

            def __init__(self_inner, options=None):
                self_inner.options = dict(options or {})
                self_inner.documents = []
                self_inner.written = False
                self_inner.closed = False
                parent.writers.append(self_inner)

            def add_document(self_inner, row_id, text):
                self_inner.documents.append({
                    "row_id": int(row_id),
                    "text": str(text),
                })

            def write(self_inner, output):
                self_inner.written = True
                output.write(b"fake-ftindex")

            def close(self_inner):
                self_inner.closed = True

        self.FullTextIndexWriter = FullTextIndexWriter


def _archive_file_names(file_io, file_path):
    stream = file_io.new_input_stream(file_path)
    try:
        file_count = struct.unpack(">i", stream.read(4))[0]
        names = []
        for _ in range(file_count):
            name_len = struct.unpack(">i", stream.read(4))[0]
            names.append(stream.read(name_len).decode("utf-8"))
            data_len = struct.unpack(">q", stream.read(8))[0]
            stream.seek(stream.tell() + data_len)
        return names
    finally:
        stream.close()


class _FakeSchemaManager:

    def __init__(self, fields_by_schema_id):
        self.fields_by_schema_id = fields_by_schema_id

    def get_schema(self, schema_id):
        return types.SimpleNamespace(
            fields=[
                types.SimpleNamespace(name=name)
                for name in self.fields_by_schema_id[schema_id]
            ]
        )


# These tests inspect the Python index writers and their file layouts.
class GlobalIndexBuildTest(
        BatchModeMixin, DataEvolutionTestBase, unittest.TestCase):
    catalog_options = {'native.enabled': False}

    @pytest.fixture
    def index_catalog(self):
        self.catalog = CatalogFactory.create({'warehouse': self.warehouse, 'native.enabled': True})

    table_options = {
        'row-tracking.enabled': 'true',
        'data-evolution.enabled': 'true',
        'global-index.enabled': 'true',
        'bucket': '-1',
        'file.format': 'parquet',
    }

    def test_centroid_sharding_requires_native_build(self):
        schema = pa.schema([('embedding', pa.list_(pa.float32()))])
        table = self._create_table(pa_schema=schema, options={
            **self.table_options, 'fields.embedding.sharding': 'centroid',
        })
        with self.assertRaisesRegex(NotImplementedError, "pypaimon-rust"):
            GlobalIndexBuilder(table, 'embedding', 'ivf-pq').build()
        self.assertEqual([], GlobalIndexBuilder(table, 'embedding', 'ivf-pq', options={'sharding': 'range'}).build())
        with self.assertRaisesRegex(ValueError, "extra_fields requires a centroid-sharded vector index"):
            GlobalIndexBuilder(table, 'embedding', 'ivf-pq', options={'sharding': 'range'}, extra_fields={}).build()

    def test_centroid_bitmaps_share_the_primary_vector_index_definition(self):
        self._check_centroid_scalar_index_definition(b'B')

    def test_centroid_full_text_shares_the_primary_vector_index_definition(self):
        self._check_centroid_scalar_index_definition(b'T')

    def test_centroid_scalar_fields_require_vectors(self):
        for trained in (False, True):
            with self.subTest(trained=trained):
                with self.assertRaisesRegex(RuntimeError, 'at least one non-null vector'):
                    self._check_centroid_scalar_index_definition(None, trained)

    def _check_centroid_scalar_index_definition(self, scalar_role, trained=True):
        schema = pa.schema([('embedding', pa.list_(pa.float32())), ('status', pa.string())])
        table = self._create_table(pa_schema=schema, options={
            **self.table_options,
        })
        vectors = [[1.0, 2.0], [1.0, 2.0]] if scalar_role else [None, None]
        self._write_arrow(table, pa.table({'embedding': vectors,
                                           'status': ['ready', 'ready']},
                                          schema=schema))
        vector_id = table.field_dict['embedding'].id
        status_id = table.field_dict['status'].id
        partition = GenericRow([], [])
        from pypaimon.execution.python.index.data_evolution_index_source_meta import DataEvolutionIndexSourceMeta
        source = DataEvolutionIndexSourceMeta(1, table.table_schema.id).serialize()

        def entry(name, rows, metadata, fields=None, size=100):
            return IndexManifestEntry(0, partition, 0, IndexFileMeta(
                'ivf-flat', name, size, rows,
                global_index_meta=GlobalIndexMeta(0, 1, vector_id, fields, metadata, source)))

        def descriptor(role, number, offset, size):
            return struct.pack('>8sBciqq', b'PAIMCENT', 1, role, number, offset, size)

        router = descriptor(b'R', 2 if trained else 0, 0, 0) + b'l2'
        centroid_files = [entry('router', 0, router, [status_id], 100 if trained else 0)]
        if scalar_role:
            scalar_payload = (b'{}' if scalar_role == b'T'
                              else SortedIndexFileMeta(b'ready', b'ready', False).serialize())
            for offset in range(2):
                shard = descriptor(b'S', 0, offset, 1) + struct.pack('>i', 1)
                scalar = descriptor(scalar_role, status_id, offset, 1) + scalar_payload
                centroid_files.append(entry('shard-%d' % offset, 1, shard, [status_id]))
                centroid_files.append(entry('scalar-%d' % offset, 1, scalar, [status_id]))

        commit = table.new_batch_write_builder().new_commit()
        try:
            commit.commit([CommitMessage((), 0, [], index_adds=centroid_files)])
        finally:
            commit.close()

        self.assertEqual(0, table.create_global_index('embedding', 'ivf-flat'))
        self.assertEqual(len(centroid_files), table.drop_global_index('embedding', 'ivf-flat', dry_run=True))

        ignore = table.copy({'global-index.column-update-action': 'IGNORE'})
        builder = ignore.new_batch_write_builder()
        commit = builder.new_commit()
        try:
            with self.assertRaisesRegex(RuntimeError, "active centroid index with scalar fields"):
                commit.commit(builder.new_update().update_by_arrow_with_row_id(
                    pa.table({'_ROW_ID': [0], 'status': ['changed']})))
        finally:
            commit.close()

        commit = table.new_batch_write_builder().new_commit()
        try:
            with self.assertRaisesRegex(RuntimeError, "overlapping row range"):
                commit.commit([CommitMessage((), 0, [], index_adds=[entry('range', 2, b'{}')])])
        finally:
            commit.close()
        self.assertEqual(len(centroid_files), table.drop_global_index('embedding', 'ivf-flat'))
        self.assertEqual([], IndexManifestFile(table).read_snapshot(table.latest_snapshot()))

    @pytest.mark.usefixtures("index_catalog")
    def test_vector_build_preserves_field_option_formats(self):
        schema = pa.schema([('id', pa.int32()), ('embedding', pa.list_(pa.float32()))])
        configurations = {
            'shared': {'fields.embedding.index-options':
                       '{"dimension":768,"nlist":64,"distance.metric":"cosine","train.sample-ratio":0.5}'},
            'legacy': {'fields.embedding.pk-vector.index.options':
                       '{"dimension":768,"nlist":64,"train.sample-ratio":0.5}',
                       'fields.embedding.pk-vector.distance.metric': 'cosine'},
            'dlf': {'fields.embedding.dimension': '768', 'fields.embedding.nlist': '64',
                    'fields.embedding.distance.metric': 'cosine',
                    'fields.embedding.train.sample-ratio': '0.5'},
        }
        for name, field_options in configurations.items():
            with self.subTest(configuration=name):
                options = dict(self.table_options, **{
                    'global-index.ivf-pq.index-columns': 'embedding',
                    'ivf-pq.dimension': '128', 'ivf-pq.nlist': '32'})
                if name == 'legacy':
                    options.update({'ivf-pq.dimension': '768', 'ivf-pq.nlist': '64'})
                options.update(field_options)
                table = self._create_table(pa_schema=schema, options=options)
                request = GlobalIndexBuilder(table, 'embedding', 'ivf-pq')
                actual = self._native_build_options(request)
                for key, value in options.items():
                    self.assertEqual(value, actual[key])

    @pytest.mark.usefixtures("index_catalog")
    def test_scalar_and_full_text_builds_preserve_field_options(self):
        schema = pa.schema([('id', pa.int32()), ('name', pa.string())])
        for kind, key, value in (('btree', 'btree-index.block-size', '4 kb'),
                                 ('bitmap', 'bitmap-index.dictionary-block-size', '8 kb'),
                                 ('full-text', 'full-text.tokenizer', 'raw')):
            with self.subTest(index_type=kind):
                short_key = key.split('.', 1)[1]
                options = dict(self.table_options, **{
                    'global-index.%s.index-columns' % kind: 'name',
                    'fields.name.index-options': '{"%s":"%s"}' % (short_key, value)})
                table = self._create_table(pa_schema=schema, options=options)
                actual = self._native_build_options(GlobalIndexBuilder(table, 'name', kind))
                for name, configured in options.items():
                    self.assertEqual(configured, actual[name])

    @pytest.mark.usefixtures("index_catalog")
    def test_build_keeps_table_and_user_options(self):
        schema = pa.schema([('id', pa.int32()), ('embedding', pa.list_(pa.float32()))])
        for kind in ('ivf-pq', 'diskann'):
            with self.subTest(index_type=kind):
                values = dict(self.table_options, **{
                    'global-index.' + kind + '.index-columns': 'embedding',
                    'fields.embedding.index-options': '{"dimension":2,"metric":"COSINE"}',
                    'opaque.table.option': 'table'})
                table = self._create_table(pa_schema=schema, options=values)
                user = {'opaque.user.option': 'user', 'vindex.build.granule.enabled': 'true'}
                actual = self._native_build_options(GlobalIndexBuilder(table, 'embedding', kind, options=user))
                for key, value in dict(values, **user).items():
                    self.assertEqual(value, actual[key])

    @pytest.mark.usefixtures("index_catalog")
    def test_build_preserves_option_sources(self):
        from pypaimon.execution.native.write import native_index_build
        from pypaimon.execution.native.table import _resolved_schema_json
        from unittest.mock import Mock

        schema = pa.schema([('id', pa.int32()), ('embedding', pa.list_(pa.float32()))])
        table = self._create_table(pa_schema=schema, options=dict(self.table_options, **{
            'ivf-pq.metric': 'l2'}))
        sdk = types.ModuleType('pypaimon_rust.datafusion')
        sdk.GlobalIndexBuildBuilder = types.SimpleNamespace(supports_index_type=lambda kind: True)
        for metric in ('cosine', None):
            with self.subTest(metric=metric):
                request = GlobalIndexBuilder(table, 'embedding', 'ivf-pq', options={'ivf-pq.metric': metric})
                native = Mock()
                native.build.return_value = []
                proxy = types.SimpleNamespace(new_global_index_build_builder=lambda: native)
                with patch.dict(sys.modules, {'pypaimon_rust.datafusion': sdk}), \
                        patch.object(native_index_build, '_native_table', return_value=proxy) as bridge:
                    self.assertEqual([], request.build())
                captured = bridge.call_args[0][0]
                self.assertFalse(captured.is_snapshot_pinned())
                schema = json.loads(_resolved_schema_json(captured))
                actual = native.with_options.call_args[0][0]
                if metric is None:
                    self.assertNotIn('ivf-pq.metric', schema['options'])
                    self.assertNotIn('ivf-pq.metric', actual)
                else:
                    self.assertIs(table, captured)
                    self.assertEqual('l2', schema['options']['ivf-pq.metric'])
                    self.assertEqual({'ivf-pq.metric': metric}, actual)
                self.assertEqual('l2', table.table_schema.options['ivf-pq.metric'])

    @pytest.mark.usefixtures("index_catalog")
    def test_build_preserves_dimension_override_source(self):
        schema = pa.schema([('id', pa.int32()), ('embedding', pa.list_(pa.float32()))])
        table = self._create_table(pa_schema=schema, options=dict(self.table_options, **{
            'ivf-flat.dimension': '4'}))
        self._native_build_options(GlobalIndexBuilder(
            table, 'embedding', 'ivf-flat', options={'ivf-flat.index.dimension': '2'}))
        self.assertEqual('4', self._captured_native_table.table_schema.options['ivf-flat.dimension'])
        self.assertNotIn('ivf-flat.index.dimension', self._captured_native_table.table_schema.options)

    @pytest.mark.usefixtures("index_catalog")
    def test_build_preserves_typed_parallelism(self):
        key = 'global-index.build.parallelism'
        schema = pa.schema([('id', pa.int32()), ('embedding', pa.list_(pa.float32()))])
        for source in ('table', 'build'):
            for value, expected in ((2.0, '2'), (True, '1'), (None, None)):
                with self.subTest(source=source, value=value):
                    values = dict(self.table_options, **{key: '3'})
                    table = self._create_table(pa_schema=schema, options=values)
                    if source == 'table':
                        table = table.copy({key: value})
                    actual = self._native_build_options(GlobalIndexBuilder(
                        table, 'embedding', 'ivf-flat', options={key: value} if source == 'build' else {}))
                    self.assertEqual(expected, actual.get(key))

    @pytest.mark.usefixtures("index_catalog")
    def test_build_parallelism_override_ignores_invalid_typed_default(self):
        key = 'global-index.build.parallelism'
        schema = pa.schema([('id', pa.int32()), ('embedding', pa.list_(pa.float32()))])
        for value in (float('nan'), float('inf')):
            with self.subTest(value=value):
                table = self._create_table(pa_schema=schema, options=dict(
                    self.table_options, **{key: value}))
                actual = self._native_build_options(GlobalIndexBuilder(
                    table, 'embedding', 'ivf-flat', options={key: '2'}))
                self.assertEqual('2', actual[key])

    def _native_build_options(self, request):
        from unittest.mock import Mock
        from pypaimon.execution.native.write import native_index_build

        native = Mock()
        native.build.return_value = []
        sdk = types.ModuleType('pypaimon_rust.datafusion')
        sdk.GlobalIndexBuildBuilder = types.SimpleNamespace(supports_index_type=lambda kind: True)
        proxy = types.SimpleNamespace(new_global_index_build_builder=lambda: native)
        with patch.dict(sys.modules, {'pypaimon_rust.datafusion': sdk}), \
                patch.object(native_index_build, '_native_table', return_value=proxy) as bridge:
            self.assertEqual([], request.build())
        self._captured_native_table = bridge.call_args[0][0]
        from pypaimon.execution.native.table import _resolved_schema_json
        options = json.loads(_resolved_schema_json(self._captured_native_table))['options']
        options.update(native.with_options.call_args[0][0])
        return options

    def test_full_text_build_and_raw_fallback_share_field_options(self):
        from pypaimon.execution.python.read.search.full_text_read import DataEvolutionFullTextRead
        from pypaimon.globalindex.vector_search_result import DictBasedScoredIndexResult
        from pypaimon.execution.python.read.search.full_text_search_split import RawFullTextSearchSplit

        schema = pa.schema([('id', pa.int32()), ('content', pa.string())])
        configurations = {
            'shared': {'fields.content.index-options':
                       '{"tokenizer":"raw","lower-case":false,"stop-words":["paimon","lake"]}'},
            'legacy': {'fields.content.pk-full-text.index.options': '{"tokenizer":"raw"}'},
            'dlf': {'full-text.tokenizer': 'raw'},
        }
        for name, field_options in configurations.items():
            with self.subTest(configuration=name):
                options = dict(self.table_options, **{'global-index.full-text.index-column': 'content'})
                options.update(field_options)
                table = self._create_table(pa_schema=schema, options=options)
                self._write_arrow(table, pa.table({'id': [1], 'content': ['Raw Text']}, schema=schema))
                ftindex = _FakeFullTextForBuild()
                with patch.dict(sys.modules, {'paimon_ftindex': ftindex}):
                    self.assertEqual(1, table.create_global_index('content', index_type=FULL_TEXT_IDENTIFIER))
                    self._write_arrow(table, pa.table({'id': [2], 'content': ['Raw Text']}, schema=schema))
                    read = DataEvolutionFullTextRead(table, 10, table.field_dict['content'], '{}')
                    with patch('pypaimon.execution.python.read.search.full_text_read._search_raw_full_text',
                               return_value=DictBasedScoredIndexResult({1: 1.0})) as search:
                        result = read.read([RawFullTextSearchSplit([Range(1, 1)])])
                    self.assertEqual([1], list(result.results()))
                    self.assertEqual(b'fake-ftindex', search.call_args[0][0])
                expected = {'tokenizer': 'raw'}
                if name == 'shared':
                    expected['lower-case'] = 'false'
                    expected['stop-words'] = 'paimon;lake'
                self.assertEqual(expected, ftindex.writers[0].options)
                self.assertEqual(dict(expected, **{'searcher-pool.max-size': '0'}), ftindex.writers[1].options)
                self.assertTrue(all(writer.closed for writer in ftindex.writers))

    def test_declared_vector_index_keeps_data_evolution_single_and_batch_reads(self):
        schema = pa.schema([('id', pa.int32()), ('embedding', pa.list_(pa.float32()))])
        options = dict(self.table_options, **{
            'global-index.ivf-pq.index-columns': 'embedding', 'ivf-pq.dimension': '2',
            'ivf-pq.distance.metric': 'l2', 'vector-index.search-mode': 'full'})
        table = self._create_table(pa_schema=schema, options=options)
        self._write_arrow(table, pa.table({'id': [1, 2], 'embedding': [[1.0, 0.0], [0.0, 1.0]]}, schema=schema))
        single = (table.new_vector_search_builder().with_vector_column('embedding').with_limit(1)
                  .with_query_vector([1.0, 0.0]))
        batch = (table.new_batch_vector_search_builder().with_vector_column('embedding').with_limit(1)
                 .with_query_vectors([[0.0, 1.0]]))
        from pypaimon.execution.python.read.search.factories import _is_primary_key_vector_search
        self.assertFalse(_is_primary_key_vector_search(single))
        self.assertFalse(_is_primary_key_vector_search(batch))
        self.assertEqual([0], list(single.execute_local().results()))
        self.assertEqual([1], list(batch.execute_batch_local()[0].results()))

    def test_sorted_build_indexes_deleted_physical_rows_like_java(self):
        for kind in (BTREE_IDENTIFIER, BITMAP_IDENTIFIER):
            with self.subTest(kind=kind):
                options = dict(self.table_options)
                options.update({'deletion-vectors.enabled': 'true'})
                table = self._create_table(options=options)
                self._write_arrow(table, pa.table({
                    'id': [1, 2, 3], 'name': ['a', 'b', 'a'],
                    'age': [10, 20, 30], 'city': ['x', 'y', 'z'],
                }, schema=self.pa_schema))
                builder = table.new_batch_write_builder()
                commit = builder.new_commit()
                try:
                    commit.commit(builder.new_update().delete_by_row_id([0, 2]))
                finally:
                    commit.close()
                # Both deleted keys and the live key belong to index coverage.
                self.assertEqual(1, table.create_global_index('name', index_type=kind))
                entries = IndexManifestFile(table).read_snapshot(
                    table.latest_snapshot(), lambda e: e.index_file.index_type == kind)
                self.assertEqual(3, sum(e.index_file.row_count for e in entries))
                self.assertEqual([(0, 2)], [(e.index_file.global_index_meta.row_range_start,
                                            e.index_file.global_index_meta.row_range_end) for e in entries])
                read = table.new_read_builder()
                rows = read.new_read().to_arrow(read.new_scan().plan().splits())
                self.assertEqual([2], rows.column('id').to_pylist())
                self.assertEqual(0, table.create_global_index('name', index_type=kind))

    def test_scalar_scan_includes_unindexed_rows_by_default(self):
        schema = pa.schema([('id', pa.int32()), ('name', pa.string())])
        table = self._create_table(pa_schema=schema)
        self._write_arrow(table, pa.table({'id': [1], 'name': ['match']}, schema=schema))
        self.assertEqual(1, table.create_global_index('name'))
        self._write_arrow(table, pa.table({'id': [2], 'name': ['match']}, schema=schema))

        for options, expected in [
            ({}, [1, 2]),
            ({'global-index.search-mode': 'fast'}, [1]),
            ({'global-index.search-mode': 'fast', 'scalar-index.search-mode': 'full'}, [1, 2]),
        ]:
            with self.subTest(options=options):
                builder = table.copy(options).new_read_builder()
                builder.with_filter(builder.new_predicate_builder().equal('name', 'match'))
                result = builder.new_read().to_arrow(builder.new_scan().plan().splits())
                self.assertEqual(expected, sorted(result.column('id').to_pylist()))

    def test_btree_all_match_from_split_index_manifest(self):
        schema = pa.schema([('name', pa.string())])
        table = self._create_table(pa_schema=schema)
        self._write_arrow(table, pa.table({'name': ['match'] * 4}, schema=schema))
        added = table.create_global_index('name', options={'sorted-index.records-per-range': '2'})
        self.assertEqual(2, added)
        predicate = table.new_read_builder().new_predicate_builder().equal('name', 'match')
        with DataEvolutionGlobalIndexScanner.create(table, predicate=predicate) as scanner:
            with patch.object(table.file_io, 'new_input_stream', side_effect=AssertionError('Unexpected index IO')):
                result = scanner.scan(predicate)
        self.assertTrue(result.is_exact())
        self.assertEqual([0, 1, 2, 3], result.results().to_list())

    def test_create_btree_global_index_from_python(self):
        table = self._create_table()
        self._write_arrow(table, pa.table(
            {
                'id': [3, 1, 2, 2],
                'name': ['c', 'a', 'b1', 'b2'],
                'age': [30, 10, 20, 21],
                'city': ['z', 'x', 'y', 'y2'],
            },
            schema=self.pa_schema,
        ))

        added = table.create_global_index(
            'id',
            options={
                'sorted-index.records-per-range': '2',
                'btree-index.bloom-filter.enabled': 'true',
            },
        )

        self.assertEqual(2, added)
        snapshot = table.snapshot_manager().get_latest_snapshot()
        self.assertIsNotNone(snapshot.index_manifest)

        entries = IndexManifestFile(table).read_snapshot(snapshot)
        self.assertEqual(2, len(entries))
        self.assertEqual({'btree'}, {e.index_file.index_type for e in entries})
        self.assertEqual({0}, {e.index_file.global_index_meta.row_range_start for e in entries})
        self.assertEqual({3}, {e.index_file.global_index_meta.row_range_end for e in entries})

        paths = table.path_factory()
        for entry in entries:
            index_file = entry.index_file
            index_path = paths.index_file_path(index_file)
            footer_bytes = table.file_io.read_file_range(
                index_path,
                index_file.file_size - BTreeFileFooter.ENCODED_LENGTH,
                BTreeFileFooter.ENCODED_LENGTH,
            )
            footer = BTreeFileFooter.read_footer(footer_bytes)
            self.assertIsNotNone(footer.bloom_filter_handle)

        read_builder = table.new_read_builder()
        predicate = read_builder.new_predicate_builder().equal('id', 2)
        with DataEvolutionGlobalIndexScanner.create(
                table,
                predicate=predicate,
                snapshot=snapshot) as scanner:
            result = scanner.scan(predicate)

        self.assertEqual(
            [Range(2, 3)],
            result.results().to_range_list(),
        )

        table_name = table.identifier.get_full_name()
        table_indexes = self.catalog.get_table(table_name + '$table_indexes')
        index_read_builder = table_indexes.new_read_builder().with_projection([
            'index_type',
            'index_field_name',
            'row_range_start',
            'row_range_end',
        ])
        index_table = index_read_builder.new_read().to_arrow(
            index_read_builder.new_scan().plan().splits())
        self.assertEqual(2, index_table.num_rows)
        self.assertEqual(['btree', 'btree'],
                         index_table.column('index_type').to_pylist())
        self.assertEqual(['id', 'id'],
                         index_table.column('index_field_name').to_pylist())
        self.assertEqual([0, 0],
                         index_table.column('row_range_start').to_pylist())
        self.assertEqual([3, 3],
                         index_table.column('row_range_end').to_pylist())

        key_ranges = self.catalog.get_table(table_name + '$file_key_ranges')
        range_read_builder = key_ranges.new_read_builder().with_projection([
            'file_path',
            'record_count',
            'first_row_id',
        ])
        range_table = range_read_builder.new_read().to_arrow(
            range_read_builder.new_scan().plan().splits())
        self.assertEqual(1, range_table.num_rows)
        file_path = range_table.column('file_path').to_pylist()[0]
        self.assertIn('/bucket-0/', file_path)
        self.assertEqual([4], range_table.column('record_count').to_pylist())
        self.assertEqual([0], range_table.column('first_row_id').to_pylist())

        dv_ranges_type = table_indexes.row_type().fields[6].type
        self.assertIsInstance(dv_ranges_type, ArrayType)
        self.assertIsInstance(dv_ranges_type.element, RowType)
        self.assertEqual(
            ['f0', 'f1', 'f2', '_CARDINALITY'],
            [field.name for field in dv_ranges_type.element.fields],
        )

        self.assertEqual(2, table.drop_global_index('id', dry_run=True))
        self.assertEqual(2, len(IndexManifestFile(table).read_snapshot(table.latest_snapshot())))

        self.assertEqual(2, table.drop_global_index('id'))
        latest_snapshot = table.snapshot_manager().get_latest_snapshot()
        self.assertEqual([], IndexManifestFile(table).read_snapshot(latest_snapshot))

        index_read_builder = table_indexes.new_read_builder()
        index_table = index_read_builder.new_read().to_arrow(
            index_read_builder.new_scan().plan().splits())
        self.assertEqual(0, index_table.num_rows)

    def test_stale_global_index_commit_conflicts_when_data_files_removed(self):
        table = self._create_table()
        self._write_arrow(table, pa.table(
            {
                'id': [1, 2, 3, 4],
                'name': ['a', 'b', 'c', 'd'],
                'age': [10, 20, 30, 40],
                'city': ['x', 'y', 'z', 'w'],
            },
            schema=self.pa_schema,
        ))

        messages = GlobalIndexBuilder(
            table,
            'id',
            options={'sorted-index.records-per-range': '2'},
        ).build()
        self.assertGreater(sum(message.added_index_count() for message in messages), 0)

        overwrite_wb = table.new_batch_write_builder().overwrite({})
        overwrite_write = overwrite_wb.new_write()
        overwrite_commit = overwrite_wb.new_commit()
        overwrite_write.write_arrow(pa.table(
            {
                'id': [5, 6],
                'name': ['e', 'f'],
                'age': [50, 60],
                'city': ['new1', 'new2'],
            },
            schema=self.pa_schema,
        ))
        overwrite_commit.commit(overwrite_write.prepare_commit())
        overwrite_write.close()
        overwrite_commit.close()

        stale_commit = table.new_batch_write_builder().new_commit()
        with self.assertRaises(RuntimeError) as ctx:
            stale_commit.commit(messages)
        stale_commit.close()
        self.assertIn(
            'Global index row ID existence conflict',
            str(ctx.exception),
        )
        self.assertEqual(
            [],
            IndexManifestFile(table).read_snapshot(table.latest_snapshot()),
        )

    def test_create_bitmap_global_index_from_python(self):
        table = self._create_table()
        self._write_arrow(table, pa.table(
            {
                'id': [1, 2, 3, 4, 5],
                'name': ['a', 'b', 'c', 'd', 'e'],
                'age': [10, 20, 30, 40, 50],
                'city': ['vip', 'trial', None, 'vip', 'blocked'],
            },
            schema=self.pa_schema,
        ))

        added = table.create_global_index(
            'city',
            index_type='bitmap',
            options={
                'sorted-index.records-per-range': '2',
                'bitmap-index.dictionary-block-size': '1 b',
            },
        )

        self.assertEqual(3, added)
        snapshot = table.snapshot_manager().get_latest_snapshot()
        entries = IndexManifestFile(table).read_snapshot(snapshot)
        self.assertEqual(3, len(entries))
        self.assertEqual({'bitmap'}, {e.index_file.index_type for e in entries})
        self.assertEqual([1, 2, 2],
                         sorted(e.index_file.row_count for e in entries))
        self.assertEqual(
            {0},
            {e.index_file.global_index_meta.row_range_start for e in entries},
        )
        self.assertEqual(
            {4},
            {e.index_file.global_index_meta.row_range_end for e in entries},
        )

        read_builder = table.new_read_builder()
        predicate_builder = read_builder.new_predicate_builder()
        cases = [
            (predicate_builder.is_in('city', ['vip', 'trial']),
             [Range(0, 1), Range(3, 3)]),
            (predicate_builder.is_null('city'), [Range(2, 2)]),
            (predicate_builder.not_equal('city', 'blocked'),
             [Range(0, 1), Range(3, 3)]),
        ]
        for predicate, expected in cases:
            with DataEvolutionGlobalIndexScanner.create(
                    table,
                    predicate=predicate,
                    snapshot=snapshot) as scanner:
                result = scanner.scan(predicate)
            self.assertEqual(expected, result.results().to_range_list())

    def test_create_bitmap_global_index_rejects_unsupported_compression(self):
        table = self._create_table()
        self._write_arrow(table, pa.table(
            {
                'id': [1],
                'name': ['a'],
                'age': [10],
                'city': ['vip'],
            },
            schema=self.pa_schema,
        ))

        with self.assertRaisesRegex(ValueError, 'bitmap-index.compression=none'):
            table.create_global_index(
                'city',
                index_type='bitmap',
                options={'bitmap-index.compression': 'lz4'},
            )

    def test_sorted_index_records_per_file_matches_java_floating_factor(self):
        table = self._create_table()
        rows = list(range(12))
        self._write_arrow(table, pa.table(
            {
                'id': rows,
                'name': ['n%s' % i for i in rows],
                'age': rows,
                'city': ['c%s' % i for i in rows],
            },
            schema=self.pa_schema,
        ))

        added = table.create_global_index(
            'id',
            options={'sorted-index.records-per-file': '10'},
        )

        self.assertEqual(1, added)

    def test_create_global_index_uses_external_path(self):
        external_root = 'file://%s' % os.path.join(
            self.tempdir, 'global-index-external,archive')
        options = dict(self.table_options)
        options['global-index.external-path'] = external_root
        table = self._create_table(options=options)
        self._write_arrow(table, pa.table(
            {
                'id': [1, 2],
                'name': ['a', 'b'],
                'age': [10, 20],
                'city': ['x', 'y'],
            },
            schema=self.pa_schema,
        ))

        self.assertEqual(1, table.create_global_index('id'))

        snapshot = table.snapshot_manager().get_latest_snapshot()
        entries = IndexManifestFile(table).read_snapshot(snapshot)
        self.assertEqual(1, len(entries))
        external_path = entries[0].index_file.external_path
        self.assertIsNotNone(external_path)
        self.assertTrue(external_path.startswith(external_root + '/'))
        self.assertTrue(table.file_io.exists(external_path))

    def test_python_index_files_rotate_across_external_roots(self):
        roots = ['file://%s' % os.path.join(self.tempdir, name) for name in ('index-a', 'index-b')]
        options = {
            **self.table_options,
            'global-index.external-paths': ','.join(roots),
        }
        table = self._create_table(options=options)
        self._write_arrow(table, pa.table(
            {'id': [1, 2, 3, 4], 'name': ['a'] * 4, 'age': [10] * 4, 'city': ['x'] * 4},
            schema=self.pa_schema,
        ))
        self.assertEqual(4, table.create_global_index('id', options={'sorted-index.records-per-file': '1'}))
        snapshot = table.snapshot_manager().get_latest_snapshot()
        paths = [entry.index_file.external_path for entry in IndexManifestFile(table).read_snapshot(snapshot)]
        self.assertTrue(all(table.file_io.exists(path) for path in paths))
        allocated = [path.rsplit('/', 1)[0] for path in paths]
        self.assertEqual(2, allocated.count(roots[0]))
        self.assertEqual(2, allocated.count(roots[1]))
        self.assertEqual(allocated[:2], allocated[2:])

    def test_create_global_index_skips_existing_ranges(self):
        table = self._create_table()
        self._write_arrow(table, pa.table(
            {
                'id': [3, 1, 2, 2],
                'name': ['c', 'a', 'b1', 'b2'],
                'age': [30, 10, 20, 21],
                'city': ['z', 'x', 'y', 'y2'],
            },
            schema=self.pa_schema,
        ))
        options = {'sorted-index.records-per-range': '2'}

        self.assertEqual(2, table.create_global_index('id', options=options))
        snapshot = table.snapshot_manager().get_latest_snapshot()
        self.assertEqual(2, len(IndexManifestFile(table).read_snapshot(snapshot)))

        self.assertEqual(0, table.create_global_index('id', options=options))

        latest_snapshot = table.snapshot_manager().get_latest_snapshot()
        self.assertEqual(2, len(IndexManifestFile(table).read_snapshot(latest_snapshot)))

        self._write_arrow(table, pa.table(
            {
                'id': [5, 4],
                'name': ['e', 'd'],
                'age': [50, 40],
                'city': ['v', 'u'],
            },
            schema=self.pa_schema,
        ))

        self.assertEqual(1, table.create_global_index('id', options=options))
        latest_snapshot = table.snapshot_manager().get_latest_snapshot()
        entries = sorted(
            IndexManifestFile(table).read_snapshot(latest_snapshot),
            key=lambda entry: (
                entry.index_file.global_index_meta.row_range_start,
                entry.index_file.file_name,
            ),
        )
        self.assertEqual(
            [(0, 3), (0, 3), (4, 5)],
            [
                (
                    entry.index_file.global_index_meta.row_range_start,
                    entry.index_file.global_index_meta.row_range_end,
                )
                for entry in entries
            ],
        )
        self.assertEqual(0, table.create_global_index('id', options=options))
        self.assertEqual(
            3,
            len(IndexManifestFile(table).read_snapshot(table.latest_snapshot())),
        )

    def test_create_btree_global_index_for_java_scalar_types(self):
        schema = pa.schema([
            ('flag', pa.bool_()),
            ('amount', pa.decimal128(10, 2)),
            ('dt', pa.date32()),
            ('ts', pa.timestamp('us')),
            ('payload', pa.string()),
        ])
        table = self._create_table(pa_schema=schema, options=self.table_options)
        self._write_arrow(table, pa.table(
            {
                'flag': [True, False, True],
                'amount': [
                    Decimal('10.25'), Decimal('20.50'), Decimal('30.75')],
                'dt': [
                    date(2026, 6, 18),
                    date(2026, 6, 19),
                    date(2026, 6, 20),
                ],
                'ts': [
                    datetime(2026, 6, 18, 10, 0, 0, 123456),
                    datetime(2026, 6, 19, 10, 0, 0, 123456),
                    datetime(2026, 6, 20, 10, 0, 0, 123456),
                ],
                'payload': ['a', 'b', 'c'],
            },
            schema=schema,
        ))

        for column in ['flag', 'amount', 'dt', 'ts']:
            self.assertEqual(1, table.create_global_index(column))

    def test_create_vindex_global_index_from_python(self):
        self._check_create_vindex_global_index(False)

    def test_create_vindex_global_index_with_shared_field_options(self):
        self._check_create_vindex_global_index(True)

    def _check_create_vindex_global_index(self, shared_options):
        schema = pa.schema([
            ('id', pa.int32()),
            ('embedding', pa.list_(pa.float32())),
        ])
        table_options = dict(self.table_options, **{'read.batch-size': '1'})
        if shared_options:
            table_options.update({
                'global-index.ivf-flat.index-columns': 'embedding',
                'ivf-flat.dimension': '2',
                'ivf-flat.nlist': '32',
                'fields.embedding.index-options': '{"nlist":1,"distance.metric":"l2"}',
            })
        table = self._create_table(pa_schema=schema, options=table_options)
        vectors = pa.array(
            [[1.0, 0.0], [0.0, 1.0], None],
            type=pa.list_(pa.float32()),
        )
        self._write_arrow(table, pa.table(
            {'id': [1, 2, 3], 'embedding': vectors},
            schema=schema,
        ))

        old_module = sys.modules.get("paimon_vindex")
        sys.modules["paimon_vindex"] = types.SimpleNamespace(
            VectorIndexTrainer=_FakeVectorIndexTrainer,
            VectorIndexWriter=_FakeVectorIndexWriter)
        _FakeVectorIndexWriter.instances = []
        try:
            added = table.create_global_index(
                'embedding',
                index_type='ivf-flat',
                options=None if shared_options else {
                    'ivf-flat.dimension': '2',
                    'ivf-flat.distance.metric': 'l2',
                    'ivf-flat.nlist': '1',
                },
            )
        finally:
            if old_module is None:
                sys.modules.pop("paimon_vindex", None)
            else:
                sys.modules["paimon_vindex"] = old_module

        self.assertEqual(1, added)
        self.assertEqual(1, len(_FakeVectorIndexWriter.instances))
        fake_writer = _FakeVectorIndexWriter.instances[0]
        self.assertEqual('ivf_flat', fake_writer.options['index.type'])
        self.assertEqual('2', fake_writer.options['dimension'])
        self.assertEqual('l2', fake_writer.options['metric'])
        self.assertEqual('1', fake_writer.options['nlist'])
        self.assertEqual([[1.0, 0.0], [0.0, 1.0]], fake_writer.trained)
        self.assertEqual([0, 1], fake_writer.added_ids)
        self.assertEqual([[1.0, 0.0], [0.0, 1.0]], fake_writer.added_vectors)
        self.assertTrue(fake_writer.closed)

        snapshot = table.snapshot_manager().get_latest_snapshot()
        entries = IndexManifestFile(table).read_snapshot(snapshot)
        self.assertEqual(1, len(entries))
        entry = entries[0]
        self.assertEqual('ivf-flat', entry.index_file.index_type)
        self.assertEqual(3, entry.index_file.row_count)
        self.assertEqual(b'{}', bytes(entry.index_file.global_index_meta.index_meta))
        self.assertTrue(table.file_io.exists(
            table.path_factory().index_file_path(entry.index_file)))

    @pytest.mark.python_only
    def test_create_vindex_streaming_failure_cleans_resources(self):

        schema = pa.schema([('embedding', pa.list_(pa.float32()))])
        table = self._create_table(pa_schema=schema, options=dict(
            self.table_options, **{'read.batch-size': '1'}))
        self._write_arrow(table, pa.table(
            {'embedding': [[1.0, 0.0], [0.0, 1.0], [0.5, 0.5]]}, schema=schema))
        snapshot_id = table.snapshot_manager().get_latest_snapshot().id
        original_write = VindexVectorIndexWriter.write_batch
        original_batches = PythonTableRead._arrow_batch_generator
        temp_paths = []
        closed = []
        generators = []

        def failing_write(writer, vector, row_id):
            original_write(writer, vector, row_id)
            if 1 in row_id.to_pylist():
                temp_paths.extend([writer._row_id_temp_path, writer._vector_temp_path])
                raise RuntimeError('injected write failure')

        def tracked_batches(reader, *args):
            def generate():
                try:
                    yield from original_batches(reader, *args)
                finally:
                    closed.append(True)
            generator = generate()
            generators.append(generator)
            return generator

        with patch.object(VindexVectorIndexWriter, 'write_batch', failing_write), \
                patch.object(PythonTableRead, '_arrow_batch_generator', tracked_batches):
            with self.assertRaisesRegex(RuntimeError, 'injected write failure'):
                table.create_global_index('embedding', index_type='ivf-flat', options={
                    'ivf-flat.dimension': '2',
                })

        self.assertEqual([True], closed)
        self.assertEqual(2, len(temp_paths))
        self.assertTrue(all(not os.path.exists(path) for path in temp_paths))
        self.assertEqual(snapshot_id, table.snapshot_manager().get_latest_snapshot().id)

    def test_create_vindex_global_index_respects_row_count_per_shard(self):
        schema = pa.schema([
            ('id', pa.int32()),
            ('embedding', pa.list_(pa.float32())),
        ])
        table = self._create_table(pa_schema=schema, options=dict(
            self.table_options, **{'read.batch-size': '1'}))
        vectors = pa.array(
            [[1.0, 0.0], [0.0, 1.0], [0.5, 0.5], [0.2, 0.8], [0.9, 0.1]],
            type=pa.list_(pa.float32()),
        )
        self._write_arrow(table, pa.table(
            {'id': [1, 2, 3, 4, 5], 'embedding': vectors},
            schema=schema,
        ))

        old_module = sys.modules.get("paimon_vindex")
        sys.modules["paimon_vindex"] = types.SimpleNamespace(
            VectorIndexTrainer=_FakeVectorIndexTrainer,
            VectorIndexWriter=_FakeVectorIndexWriter)
        _FakeVectorIndexWriter.instances = []
        try:
            added = table.create_global_index(
                'embedding',
                index_type='ivf-flat',
                options={
                    'global-index.row-count-per-shard': '2',
                    'ivf-flat.dimension': '2',
                },
            )
        finally:
            if old_module is None:
                sys.modules.pop("paimon_vindex", None)
            else:
                sys.modules["paimon_vindex"] = old_module

        self.assertEqual(3, added)
        self.assertEqual(3, len(_FakeVectorIndexWriter.instances))
        self.assertEqual(
            [[0, 1], [0, 1], [0]],
            [writer.added_ids for writer in _FakeVectorIndexWriter.instances],
        )
        self.assertEqual(
            ['2', '2', '1'],
            [
                writer.options['expected-vector-count']
                for writer in _FakeVectorIndexWriter.instances
            ],
        )

        snapshot = table.snapshot_manager().get_latest_snapshot()
        entries = sorted(
            IndexManifestFile(table).read_snapshot(snapshot),
            key=lambda entry: entry.index_file.global_index_meta.row_range_start,
        )
        self.assertEqual(
            [(0, 1, 2), (2, 3, 2), (4, 4, 1)],
            [
                (
                    entry.index_file.global_index_meta.row_range_start,
                    entry.index_file.global_index_meta.row_range_end,
                    entry.index_file.row_count,
                )
                for entry in entries
            ],
        )

    def test_create_vindex_global_index_skips_existing_ranges(self):
        schema = pa.schema([
            ('id', pa.int32()),
            ('embedding', pa.list_(pa.float32())),
        ])
        table = self._create_table(pa_schema=schema, options=self.table_options)
        self._write_arrow(table, pa.table(
            {
                'id': [1, 2, 3],
                'embedding': pa.array(
                    [[1.0, 0.0], [0.0, 1.0], [0.5, 0.5]],
                    type=pa.list_(pa.float32()),
                ),
            },
            schema=schema,
        ))

        old_module = sys.modules.get("paimon_vindex")
        sys.modules["paimon_vindex"] = types.SimpleNamespace(
            VectorIndexTrainer=_FakeVectorIndexTrainer,
            VectorIndexWriter=_FakeVectorIndexWriter)
        _FakeVectorIndexWriter.instances = []
        options = {
            'global-index.row-count-per-shard': '2',
            'ivf-flat.dimension': '2',
        }
        try:
            self.assertEqual(
                2,
                table.create_global_index(
                    'embedding',
                    index_type='ivf-flat',
                    options=options,
                ),
            )
            self.assertEqual(
                0,
                table.create_global_index(
                    'embedding',
                    index_type='ivf-flat',
                    options=options,
                ),
            )

            self._write_arrow(table, pa.table(
                {
                    'id': [4, 5],
                    'embedding': pa.array(
                        [[0.2, 0.8], [0.9, 0.1]],
                        type=pa.list_(pa.float32()),
                    ),
                },
                schema=schema,
            ))

            self.assertEqual(
                2,
                table.create_global_index(
                    'embedding',
                    index_type='ivf-flat',
                    options=options,
                ),
            )
            self.assertEqual(
                0,
                table.create_global_index(
                    'embedding',
                    index_type='ivf-flat',
                    options=options,
                ),
            )
        finally:
            if old_module is None:
                sys.modules.pop("paimon_vindex", None)
            else:
                sys.modules["paimon_vindex"] = old_module

        snapshot = table.snapshot_manager().get_latest_snapshot()
        entries = sorted(
            IndexManifestFile(table).read_snapshot(snapshot),
            key=lambda entry: entry.index_file.global_index_meta.row_range_start,
        )
        self.assertEqual(
            [(0, 1), (2, 2), (3, 3), (4, 4)],
            [
                (
                    entry.index_file.global_index_meta.row_range_start,
                    entry.index_file.global_index_meta.row_range_end,
                )
                for entry in entries
            ],
        )

    def test_create_native_fulltext_global_index_from_python(self):
        schema = pa.schema([
            ('id', pa.int32()),
            ('content', pa.string()),
        ])
        table = self._create_table(pa_schema=schema, options=dict(
            self.table_options, **{'read.batch-size': '1'}))
        self._write_arrow(table, pa.table(
            {
                'id': [1, 2, 3],
                'content': [
                    'Apache Paimon full text',
                    None,
                    'Native full text search',
                ],
            },
            schema=schema,
        ))

        ftindex = _FakeFullTextForBuild()
        old_ftindex = sys.modules.get("paimon_ftindex")
        sys.modules["paimon_ftindex"] = ftindex
        try:
            added = table.create_global_index(
                'content',
                index_type=FULL_TEXT_IDENTIFIER,
                options={
                    'global-index.row-count-per-shard': '2',
                    'full-text.tokenizer': 'ngram',
                    'full-text.ngram.min-gram': '2',
                    'full-text.ngram.max-gram': '3',
                    'full-text.ngram.prefix-only': 'true',
                    'full-text.with-position': 'false',
                },
            )
        finally:
            if old_ftindex is None:
                sys.modules.pop("paimon_ftindex", None)
            else:
                sys.modules["paimon_ftindex"] = old_ftindex

        self.assertEqual(2, added)
        self.assertEqual(2, len(ftindex.writers))
        self.assertEqual(
            {
                "tokenizer": "ngram",
                "ngram.min-gram": "2",
                "ngram.max-gram": "3",
                "ngram.prefix-only": "true",
                "with-position": "false",
            },
            ftindex.writers[0].options,
        )
        self.assertEqual(
            [{'row_id': 0, 'text': 'Apache Paimon full text'}],
            ftindex.writers[0].documents,
        )
        self.assertEqual(
            [{'row_id': 0, 'text': 'Native full text search'}],
            ftindex.writers[1].documents,
        )
        self.assertTrue(all(writer.written for writer in ftindex.writers))
        self.assertTrue(all(writer.closed for writer in ftindex.writers))

        snapshot = table.snapshot_manager().get_latest_snapshot()
        entries = sorted(
            IndexManifestFile(table).read_snapshot(snapshot),
            key=lambda entry: entry.index_file.global_index_meta.row_range_start,
        )
        self.assertEqual(
            [(0, 1, 2), (2, 2, 1)],
            [
                (
                    entry.index_file.global_index_meta.row_range_start,
                    entry.index_file.global_index_meta.row_range_end,
                    entry.index_file.row_count,
                )
                for entry in entries
            ],
        )
        self.assertEqual(
            {FULL_TEXT_IDENTIFIER},
            {entry.index_file.index_type for entry in entries},
        )
        for entry in entries:
            index_options = NativeFullTextIndexOptions.deserialize(
                entry.index_file.global_index_meta.index_meta)
            self.assertEqual(
                {
                    "tokenizer": "ngram",
                    "ngram.min-gram": "2",
                    "ngram.max-gram": "3",
                    "ngram.prefix-only": "true",
                    "with-position": "false",
                },
                index_options.to_native_options(),
            )
            file_path = table.path_factory().index_file_path(entry.index_file)
            self.assertEqual(
                b"fake-ftindex",
                table.file_io.new_input_stream(file_path).read(),
            )

    def test_fulltext_writer_accepts_jieba_tokenizer(self):
        table = self._create_table()
        index_path = IndexPathProvider(table).root
        ftindex = _FakeFullTextForBuild()
        old_ftindex = sys.modules.get("paimon_ftindex")
        sys.modules["paimon_ftindex"] = ftindex
        try:
            writer = NativeFullTextIndexWriter(
                table.file_io,
                index_path,
                AtomicType('STRING'),
                {'full-text.tokenizer': 'jieba'},
            )
            writer.write('北京大学支持全文检索', 0)
            entries = writer.finish()
        finally:
            if old_ftindex is None:
                sys.modules.pop("paimon_ftindex", None)
            else:
                sys.modules["paimon_ftindex"] = old_ftindex

        self.assertEqual(1, len(entries))
        self.assertEqual([{"row_id": 0, "text": "北京大学支持全文检索"}],
                         ftindex.writers[0].documents)
        self.assertEqual({"tokenizer": "jieba"}, ftindex.writers[0].options)
        self.assertTrue(ftindex.writers[0].closed)

    def test_fulltext_options_are_passed_through(self):
        ngram = NativeFullTextIndexOptions.from_options({
            'full-text.tokenizer': 'ngram',
            'full-text.ngram.min-gram': '2',
            'full-text.ngram.max-gram': '3',
            'full-text.ngram.prefix-only': 'true',
            'full-text.lower-case': 'false',
            'full-text.custom-future-option': 'future-value',
            'unrelated': 'ignored',
        })

        self.assertEqual(
            {
                "tokenizer": "ngram",
                "ngram.min-gram": "2",
                "ngram.max-gram": "3",
                "ngram.prefix-only": "true",
                "lower-case": "false",
                "custom-future-option": "future-value",
            },
            ngram.to_native_options(),
        )

    def test_create_native_fulltext_global_index_rejects_non_string_column(self):
        table = self._create_table()
        self._write_arrow(table, pa.table(
            {
                'id': [1],
                'name': ['a'],
                'age': [10],
                'city': ['x'],
            },
            schema=self.pa_schema,
        ))

        with self.assertRaisesRegex(ValueError, 'requires string type'):
            table.create_global_index(
                'id',
                index_type=FULL_TEXT_IDENTIFIER,
            )

    def _create_legacy_fixed_bucket_table(self, bucket):
        # Older pypaimon versions skipped row tracking schema validation, so a
        # row tracking table with a fixed bucket may already exist on disk.
        # Simulate it by rewriting the committed schema file directly.
        name = self._unique_name()
        self.catalog.create_table(name, Schema.from_pyarrow_schema(
            self.pa_schema, options=self.table_options), False)
        table = self.catalog.get_table(name)
        legacy_options = dict(table.table_schema.options)
        legacy_options['bucket'] = str(bucket)
        legacy_schema = table.table_schema.copy(new_options=legacy_options)
        schema_file = schema_file_path(table, legacy_schema.id)
        table.file_io.overwrite_file_utf8(
            schema_file, JSON.to_json(legacy_schema, indent=2))

        legacy_table = self.catalog.get_table(name)
        self.assertEqual(bucket, legacy_table.options.get(CoreOptions.BUCKET))
        self.assertTrue(legacy_table.options.get(CoreOptions.ROW_TRACKING_ENABLED))
        return legacy_table

    def test_create_sorted_global_index_rejects_legacy_fixed_bucket_table(self):
        table = self._create_legacy_fixed_bucket_table(bucket=4)
        # A caller provided bucket only tunes the index build, so it must not be
        # able to pass the validation on behalf of the table.
        for index_type in (BTREE_IDENTIFIER, BITMAP_IDENTIFIER):
            for options in (None, {'bucket': '-1'}):
                with self.subTest(index_type=index_type, options=options):
                    with self.assertRaisesRegex(
                            ValueError,
                            'Global index only supports unaware-bucket tables '
                            r'\(bucket = -1\), but table .* has bucket = 4'):
                        table.create_global_index(
                            'id', index_type=index_type, options=options)
        # Rejected before building, so no index snapshot is committed.
        self.assertIsNone(table.snapshot_manager().get_latest_snapshot())

    def test_create_vindex_global_index_rejects_generic_unsupported_tables(self):
        schema = pa.schema([
            ('id', pa.int32()),
            ('embedding', pa.list_(pa.float32())),
        ])
        # Row tracking tables with a fixed bucket are rejected at schema validation,
        # so they can no longer reach the global index builder.
        bucket_options = dict(self.table_options)
        bucket_options['bucket'] = '1'
        with self.assertRaisesRegex(ValueError, 'it only support bucket = -1'):
            self._create_table(pa_schema=schema, options=bucket_options)

        dv_options = dict(self.table_options)
        dv_options['deletion-vectors.enabled'] = 'true'
        dv_table = self._create_table(pa_schema=schema, options=dv_options)
        with self.assertRaisesRegex(ValueError, 'deletion vectors'):
            dv_table.copy({'data-evolution.enabled': 'false'}).create_global_index(
                'embedding',
                index_type='ivf-flat',
                options={'ivf-flat.dimension': '2'},
            )
        with self.assertRaisesRegex(ValueError, 'deletion vectors'):
            dv_table.create_global_index('embedding', index_type=FULL_TEXT_IDENTIFIER)

    def test_build_options_cannot_change_table_deletion_vector_eligibility(self):
        for enabled in (False, True):
            with self.subTest(deletion_vectors=enabled):
                table_options = dict(self.table_options)
                table_options['deletion-vectors.enabled'] = str(enabled).lower()
                table = self._create_table(options=table_options)
                build_options = {'deletion-vectors.enabled': str(not enabled).lower()}
                if enabled:
                    with self.assertRaisesRegex(ValueError, 'deletion vectors'):
                        GlobalIndexBuilder(table, 'name', index_type=FULL_TEXT_IDENTIFIER,
                                           options=build_options).build()
                else:
                    self.assertEqual([], GlobalIndexBuilder(
                        table, 'name', index_type=FULL_TEXT_IDENTIFIER, options=build_options).build())

    def test_vindex_native_options_follow_java_mapping(self):
        data_type = ArrayType(True, AtomicType('FLOAT'))
        options = {
            'ivf-pq.dimension': '128',
            'ivf-pq.distance.metric': 'cosine',
            'ivf-pq.nlist': '256',
            'ivf-pq.pq.m': '16',
            'fields.embedding.dimension': '64',
            'fields.embedding.nlist': '512',
            'fields.embedding.pq.use-opq': 'true',
        }

        result = native_options(data_type, options, 'ivf-pq', 'embedding')

        self.assertEqual('ivf_pq', result['index.type'])
        self.assertEqual('64', result['dimension'])
        self.assertEqual('cosine', result['metric'])
        self.assertEqual('512', result['nlist'])
        self.assertEqual('16', result['pq.m'])
        self.assertEqual('true', result['use-opq'])

    def test_vindex_native_options_support_030_indexes(self):
        data_type = ArrayType(True, AtomicType('FLOAT'))
        options = {
            'ivf-rq.rq.bits': '5',
            'ivf-rq.max-bytes-per-vector': '96',
            'diskann.build-preset': 'balanced',
            'diskann.pq.code-ratio': '0.0625',
            'diskann.raw-vector-encoding': 'f16',
        }

        rq_result = native_options(
            data_type, options, 'ivf-rq', 'embedding', {})
        self.assertEqual('ivf_rq', rq_result['index.type'])
        self.assertEqual('5', rq_result['rq.bits'])
        self.assertEqual('96', rq_result['max-bytes-per-vector'])
        self.assertEqual('inner_product', rq_result['metric'])

        diskann_result = native_options(
            data_type, options, 'diskann', 'embedding', {})
        self.assertEqual('diskann', diskann_result['index.type'])
        self.assertEqual(
            'balanced', diskann_result['diskann.build-preset'])
        self.assertEqual('0.0625', diskann_result['pq.code-ratio'])
        self.assertEqual(
            'f16', diskann_result['diskann.raw-vector-encoding'])

    def test_vindex_native_options_support_050_build_options(self):
        data_type = ArrayType(True, AtomicType('FLOAT'))
        native_names = {
            'ivf.coarse-assignment': 'auto',
            'ivf.pq-encoding': 'auto',
            'ivf.train.max-points-per-centroid': '32',
            'pq.train.max-points-per-centroid': '64',
        }

        result = native_options(
            data_type, native_names, 'ivf-pq', 'embedding')
        self.assertEqual('auto', result['ivf.coarse-assignment'])
        self.assertEqual('auto', result['ivf.pq-encoding'])
        self.assertEqual('32', result['ivf.train.max-points-per-centroid'])
        self.assertEqual('64', result['pq.train.max-points-per-centroid'])

        prefixed_names = {
            'ivf-pq.ivf.coarse-assignment': 'exact',
            'fields.embedding.ivf.pq-encoding': 'canonical',
            'ivf-pq.ivf.train.max-points-per-centroid': '16',
            'fields.embedding.pq.train.max-points-per-centroid': '48',
        }
        result = native_options(
            data_type, prefixed_names, 'ivf-pq', 'embedding')
        self.assertEqual('exact', result['ivf.coarse-assignment'])
        self.assertEqual('canonical', result['ivf.pq-encoding'])
        self.assertEqual('16', result['ivf.train.max-points-per-centroid'])
        self.assertEqual('48', result['pq.train.max-points-per-centroid'])

        result = native_options(
            data_type,
            {'diskann.pq.train.max-points-per-centroid': '24'},
            'diskann',
            'embedding',
        )
        self.assertEqual('24', result['pq.train.max-points-per-centroid'])

        table_options = {'fields.embedding.ivf.pq-encoding': 'auto'}
        result = native_options(
            data_type,
            table_options,
            'ivf-pq',
            'embedding',
            {'ivf.pq-encoding': 'canonical'},
        )
        self.assertEqual('canonical', result['ivf.pq-encoding'])
        result = native_options(
            data_type, table_options, 'ivf-flat', 'embedding', {})
        self.assertNotIn('ivf.pq-encoding', result)

        with self.assertRaisesRegex(ValueError, 'ivf-flat.ivf.pq-encoding'):
            native_options(
                data_type,
                {'ivf-flat.ivf.pq-encoding': 'canonical'},
                'ivf-flat',
                'embedding',
            )
        with self.assertRaisesRegex(ValueError, 'diskann.ivf.coarse-assignment'):
            native_options(
                data_type,
                {'diskann.ivf.coarse-assignment': 'exact'},
                'diskann',
                'embedding',
            )

    def test_vindex_training_sample_ratio(self):
        options = {
            'ivf-rq.train.sample-ratio': '0.5',
            'fields.embedding.train.sample-ratio': '0.25',
        }
        self.assertEqual(
            0.25, train_sample_ratio(options, 'ivf-rq', 'embedding'))
        self.assertEqual(
            0.5, train_sample_ratio(options, 'ivf-rq', 'other'))
        self.assertEqual(
            0.5,
            train_sample_ratio(
                {'fields.embedding.train.sample-ratio': '0.75'},
                'ivf-rq',
                'embedding',
                {'ivf-rq.train.sample-ratio': '0.5'},
            ),
        )

        import numpy as np
        vectors = np.arange(20, dtype=np.float32).reshape(10, 2)
        with tempfile.TemporaryFile() as vector_file:
            vectors.tofile(vector_file)
            vector_file.flush()
            sampled = np.concatenate(list(_iter_training_batches(
                np, vector_file, 10, 2, 0.4, batch_size=3)))
        self.assertEqual(
            [[0.0, 1.0], [4.0, 5.0], [10.0, 11.0], [14.0, 15.0]],
            sampled.tolist(),
        )

    def test_split_by_contiguous_row_range_matches_java_builder(self):
        split = _FakeSplit([
            _FakeFile('a', 0, 2),
            _FakeFile('b', 4, 2),
            _FakeFile('c', 6, 1),
            _FakeFile('d', 10, 1),
        ])

        splits = _split_one_by_contiguous_row_range(split)

        self.assertEqual(
            [['a'], ['b', 'c'], ['d']],
            [[file.file_name for file in s.files] for s in splits],
        )

    def test_sorted_build_splits_omit_deletion_vectors_like_java(self):
        split = _FakeSplit([_FakeFile('a', 0, 2), _FakeFile('b', 4, 2)])
        deletion_files = [object(), object()]
        split.data_deletion_files = deletion_files
        splits = _split_one_by_contiguous_row_range(split)
        self.assertEqual([['a'], ['b']], [[file.file_name for file in s.files] for s in splits])
        self.assertTrue(all(s.data_deletion_files is None for s in splits))
        # Planning a physical build must not alter the original query split.
        self.assertIs(split.data_deletion_files, deletion_files)

    def test_split_by_global_index_shard_matches_java_default_builder(self):
        split = _FakeSplit([
            _FakeFile('a', 0, 3),
            _FakeFile('b', 3, 2),
            _FakeFile('c', 6, 3),
        ])

        shards = _split_by_global_index_shard([split], 4)

        self.assertEqual(
            [
                (['a', 'b'], 0, 3),
                (['b'], 4, 4),
                (['c'], 6, 7),
                (['c'], 8, 8),
            ],
            [
                ([file.file_name for file in shard.files], row_range.from_, row_range.to)
                for shard, row_range in shards
            ],
        )

    def test_split_by_global_index_shard_uses_unindexed_ranges(self):
        split = _FakeSplit([
            _FakeFile('a', 0, 100),
        ])

        shards = _split_by_global_index_shard(
            [split], 100, [Range(0, 9), Range(90, 99)])

        self.assertEqual(
            [
                (['a'], 0, 9),
                (['a'], 90, 99),
            ],
            [
                ([file.file_name for file in shard.files], row_range.from_, row_range.to)
                for shard, row_range in shards
            ],
        )

    def test_split_by_global_index_shard_skips_files_without_row_ids(self):
        split = _FakeSplit([
            _FakeFile('no-row-id', None, 2),
            _FakeFile('indexed', 4, 2),
        ])

        shards = _split_by_global_index_shard([split], 4)

        self.assertEqual(
            [(['indexed'], 4, 5)],
            [
                ([file.file_name for file in shard.files], row_range.from_, row_range.to)
                for shard, row_range in shards
            ],
        )

    def test_filter_non_indexable_splits_matches_java_generic_builder(self):
        split = _FakeSplit([
            _FakeFile('indexable-before', 0, 2, schema_id=0),
            _FakeFile('non-indexable', 2, 2, schema_id=1),
            _FakeFile('indexable-after-boundary', 4, 2, schema_id=0),
        ])
        table = types.SimpleNamespace(
            schema_manager=_FakeSchemaManager({
                0: ['id', 'embedding'],
                1: ['id'],
            })
        )

        splits = _filter_non_indexable_splits(
            table, [split], ['embedding'])

        self.assertEqual(1, len(splits))
        self.assertEqual(
            ['indexable-before'],
            [file.file_name for file in splits[0].files],
        )

    def test_vindex_writer_close_cleans_temp_files(self):
        schema = pa.schema([
            ('id', pa.int32()),
            ('embedding', pa.list_(pa.float32())),
        ])
        table = self._create_table(pa_schema=schema, options=self.table_options)
        writer = VindexVectorIndexWriter(
            table.file_io,
            IndexPathProvider(table).root,
            ArrayType(True, AtomicType('FLOAT')),
            'ivf-flat',
            {'ivf-flat.dimension': '2'},
            'embedding',
        )
        writer.write([1.0, 0.0], 0)
        row_id_temp_path = writer._row_id_temp_path
        vector_temp_path = writer._vector_temp_path
        self.assertTrue(os.path.exists(row_id_temp_path))
        self.assertTrue(os.path.exists(vector_temp_path))

        writer.close()

        self.assertFalse(os.path.exists(row_id_temp_path))
        self.assertFalse(os.path.exists(vector_temp_path))

    def test_java_scalar_key_serializers_round_trip(self):
        cases = [
            ('BOOLEAN', True),
            ('TINYINT', -7),
            ('SMALLINT', 1024),
            ('INT', 42),
            ('BIGINT', 1234567890123),
            ('FLOAT', 1.25),
            ('DOUBLE', 3.14159),
            ('DECIMAL(20, 5)', Decimal('-1234567890123.45678')),
            ('DATE', date(2026, 6, 18)),
            ('TIME(3)', datetime(2026, 6, 18, 1, 2, 3, 456000).time()),
            ('TIMESTAMP(6)', datetime(2026, 6, 18, 1, 2, 3, 456789)),
            ('VARCHAR(16)', 'abc'),
        ]

        for type_name, value in cases:
            with self.subTest(type_name=type_name):
                serializer = create_serializer(AtomicType(type_name))
                actual = serializer.deserialize(serializer.serialize(value))
                if type_name == 'FLOAT':
                    self.assertAlmostEqual(value, actual, places=6)
                elif type_name == 'DOUBLE':
                    self.assertAlmostEqual(value, actual, places=12)
                else:
                    self.assertEqual(value, actual)


class GenericIndexStreamingTest(unittest.TestCase):

    schema = pa.schema([
        ('embedding', pa.list_(pa.float32())),
        ('_ROW_ID', pa.int64()),
    ])

    def setUp(self):
        self.builder = object.__new__(PythonGlobalIndexBuilder)
        self.builder._table = Mock()
        self.builder._core_options = CoreOptions.from_dict({'global-index.row-count-per-shard': '10'})
        self.builder._index_columns = ['embedding']
        self.builder._index_type = 'ivf-flat'
        self.writer = Mock()
        self.writer.finish.return_value = []
        self.builder._create_generic_index_writer = Mock(return_value=self.writer)
        self.read = Mock()
        self.read.to_arrow.side_effect = AssertionError('Must not materialize a shard')
        self.context = _IndexBuildContext(self.builder, Mock(), self.read, b"source")
        self.events = []

    def _index_paths(self, roots=None):
        from pypaimon.execution.python.table_paths import PythonTablePaths
        table = self.builder._table
        table.options = CoreOptions.from_dict({'global-index.external-paths': ','.join(roots or [])})
        table.table_path = '/unused'
        table.path_factory.return_value = PythonTablePaths(table)
        return IndexPathProvider(table)

    def _batch(self, values, row_ids):
        return pa.RecordBatch.from_arrays([
            pa.array(values, type=self.schema.field(0).type),
            pa.array(row_ids, type=pa.int64()),
        ], schema=self.schema)

    def _build(self, batches):
        def generate():
            try:
                for batch in batches:
                    self.events.append('read')
                    yield batch
            finally:
                self.events.append('reader closed')

        # Retain the generator: cleanup must be explicit, not depend on GC.
        self.generator = generate()
        self.read._to_managed_arrow_batch_reader.return_value = _ClosableArrowBatchReader.from_batches(
            self.schema, self.generator)
        module = 'pypaimon.execution.python.globalindex.create_global_index'
        with patch(module + '._to_index_manifest_entries', return_value=[]):
            return self.builder._build_generic_index(
                [(_FakeSplit([]), Range(10, 19))], self.context, self._index_paths())

    def test_batches_are_written_before_reading_the_next_batch(self):
        self.builder._index_type = 'lucene'
        written = []

        def write(value, row_id):
            self.events.append('write')
            written.append((value, row_id))

        def finish():
            self.assertEqual('reader closed', self.events[-1])
            return []

        self.writer.write.side_effect = write
        self.writer.finish.side_effect = finish
        self._build([
            self._batch([], []),
            self._batch([[9.0], [10.0], None], [9, 10, 11]),
            self._batch([[19.0], [20.0]], [19, 20]),
        ])
        self.assertEqual([([10.0], 0), (None, 1), ([19.0], 9)], written)
        self.assertEqual([
            'read', 'read', 'write', 'write', 'read', 'write', 'reader closed',
        ], self.events)
        self.writer.finish.assert_called_once()
        self.writer.close.assert_called_once()
        self.read.to_arrow.assert_not_called()

    def test_vector_batches_are_bounded_and_written_before_next_read(self):
        written = []

        def write_batch(vectors, row_ids):
            self.assertLessEqual(len(row_ids), 2)
            self.events.append('write batch')
            written.extend(zip(vectors.to_pylist(), row_ids.to_pylist()))

        self.writer.write_batch.side_effect = write_batch
        with patch('pypaimon.execution.python.globalindex.create_global_index.ADD_BATCH_SIZE', 2):
            self._build([
                self._batch([], []),
                self._batch([[9.0], [10.0], None, [12.0]], [9, 10, 11, 12]),
                self._batch([[19.0], [20.0]], [19, 20]),
            ])
        self.assertEqual([([10.0], 0), (None, 1), ([12.0], 2), ([19.0], 9)], written)
        self.assertEqual([
            'read', 'read', 'write batch', 'write batch', 'read',
            'write batch', 'reader closed',
        ], self.events)
        self.writer.write.assert_not_called()
        self.writer.finish.assert_called_once()
        self.writer.close.assert_called_once()
        self.read.to_arrow.assert_not_called()

    def test_empty_input_does_not_create_a_writer(self):
        for batches in ([], [self._batch([], [])]):
            with self.subTest(batches=len(batches)):
                self.assertEqual([], self._build(batches))
                self.builder._create_generic_index_writer.assert_not_called()
                self.assertEqual('reader closed', self.events[-1])

    def test_failures_close_reader_and_writer(self):
        for failure in ('create', 'read', 'write', 'finish', 'null_row_id'):
            with self.subTest(failure=failure):
                self.setUp()
                error = RuntimeError('injected failure')
                if failure == 'create':
                    self.builder._create_generic_index_writer.side_effect = error
                elif failure in ('write', 'finish'):
                    getattr(self.writer, 'write_batch' if failure == 'write' else failure).side_effect = error

                def batches():
                    yield self._batch([[10.0]], [10])
                    if failure == 'read':
                        raise error
                    yield self._batch([[11.0]], [
                        None if failure == 'null_row_id' else 11])

                exception = ValueError if failure == 'null_row_id' else RuntimeError
                message = '_ROW_ID is null' if failure == 'null_row_id' else 'injected failure'
                with self.assertRaisesRegex(exception, message):
                    self._build(batches())
                self.assertEqual('reader closed', self.events[-1])
                if failure == 'create':
                    self.writer.close.assert_not_called()
                else:
                    self.writer.close.assert_called_once()
                if failure != 'finish':
                    self.writer.finish.assert_not_called()

    def test_build_parallelism_defaults_to_one_and_accepts_override(self):
        option = py_options.GLOBAL_INDEX_BUILD_PARALLELISM
        self.assertEqual(1, CoreOptions.from_dict({}).get(option))
        self.assertEqual(3, CoreOptions.from_dict({'global-index.build.parallelism': '3'}).get(option))

    def test_build_parallelism_must_be_positive(self):
        self.builder._core_options.set(py_options.GLOBAL_INDEX_BUILD_PARALLELISM, 0)
        with self.assertRaisesRegex(
                ValueError, "global-index.build.parallelism.*greater than 0"):
            self._build([self._batch([[10.0]], [10])])

    def test_python_parallel_build_keeps_shard_order_and_rotates_paths(self):
        self.builder._core_options.set(py_options.GLOBAL_INDEX_BUILD_PARALLELISM, 2)
        shards = [
            (_FakeSplit([]), Range(start, start + 9))
            for start in (0, 10, 20, 30)
        ]
        lock = threading.Lock()
        first_workers = threading.Barrier(2)
        active = 0
        max_active = 0

        def build_shard(_split, row_range, *_args):
            nonlocal active, max_active
            with lock:
                active += 1
                max_active = max(max_active, active)
            try:
                if row_range.from_ in (0, 10):
                    first_workers.wait(timeout=2)
                time.sleep((40 - row_range.from_) / 1000.0)
                return CommitMessage(
                    partition=(row_range.from_,),
                    bucket=0,
                    new_files=[],
                )
            finally:
                with lock:
                    active -= 1

        self.builder._build_generic_shard = Mock(side_effect=build_shard)
        roots = ['file:///a', 'file:///b']
        messages = self.builder._build_generic_index(shards, self.context, self._index_paths(roots))

        self.assertEqual(2, max_active)
        self.assertEqual(
            [(0,), (10,), (20,), (30,)],
            [message.partition for message in python_messages(messages)],
        )
        calls = self.builder._build_generic_shard.call_args_list
        allocated = [call.args[-1] for call in sorted(calls, key=lambda call: call.args[1].from_)]
        self.assertEqual(set(roots), set(allocated[:2]))
        self.assertEqual(allocated[:2], allocated[2:])

    def test_parallel_failure_deletes_completed_uncommitted_indexes(self):
        self.builder._core_options.set(py_options.GLOBAL_INDEX_BUILD_PARALLELISM, 2)
        shards = [
            (_FakeSplit([]), Range(0, 9)),
            (_FakeSplit([]), Range(10, 19)),
        ]
        first_started = threading.Event()
        failure_released = threading.Event()
        index_file = types.SimpleNamespace(
            external_path='/index/completed.index',
            file_name='completed.index',
        )
        completed = CommitMessage(
            partition=(),
            bucket=0,
            new_files=[],
            index_adds=[types.SimpleNamespace(index_file=index_file)],
        )

        def build_shard(_split, row_range, *_args):
            if row_range.from_ == 0:
                first_started.set()
                self.assertTrue(failure_released.wait(timeout=2))
                return completed
            self.assertTrue(first_started.wait(timeout=2))
            failure_released.set()
            raise RuntimeError('injected shard failure')

        self.builder._build_generic_shard = Mock(side_effect=build_shard)
        with self.assertRaisesRegex(RuntimeError, 'injected shard failure'):
            self.builder._build_generic_index(shards, self.context, self._index_paths())

        self.builder._table.file_io.delete_quietly.assert_called_once_with(
            '/index/completed.index')

    def test_submit_failure_deletes_indexes_built_before_the_failure(self):
        # ThreadPoolExecutor.submit() enqueues the work item before starting an
        # extra worker, so a submission that raises can still have its shard run
        # on an already running worker. Rollback must cover those outputs.
        self.builder._core_options.set(py_options.GLOBAL_INDEX_BUILD_PARALLELISM, 2)
        shards = [
            (_FakeSplit([]), Range(start, start + 9))
            for start in (0, 10, 20, 30)
        ]
        started = threading.Semaphore(0)
        release = threading.Event()

        def build_shard(_split, row_range, *_args):
            started.release()
            self.assertTrue(release.wait(timeout=5))
            index_file = types.SimpleNamespace(
                external_path='/index/shard-%d.index' % row_range.from_,
                file_name='shard-%d.index' % row_range.from_,
            )
            return CommitMessage(
                partition=(row_range.from_,),
                bucket=0,
                new_files=[],
                index_adds=[types.SimpleNamespace(index_file=index_file)],
            )

        self.builder._build_generic_shard = Mock(side_effect=build_shard)

        real_start = threading.Thread.start
        submits = []

        def failing_start(thread):
            if thread.name.startswith('paimon-global-index-build'):
                submits.append(thread.name)
                if len(submits) == 2:
                    # The first worker already holds a queued shard; releasing it
                    # here proves rollback sees work accepted before the failure.
                    self.assertTrue(started.acquire(timeout=5))
                    release.set()
                    raise RuntimeError("can't start new thread")
            return real_start(thread)

        with patch.object(threading.Thread, 'start', failing_start), \
                self.assertRaisesRegex(RuntimeError, "can't start new thread"):
            self.builder._build_generic_index(shards, self.context, self._index_paths())

        deleted = {
            call[0][0]
            for call in self.builder._table.file_io.delete_quietly.call_args_list
        }
        # Every shard that produced an index file is rolled back, and nothing
        # that never ran is deleted.
        built = {
            '/index/shard-%d.index' % call[0][1].from_
            for call in self.builder._build_generic_shard.call_args_list
        }
        self.assertTrue(built)
        self.assertEqual(built, deleted)

    def test_serial_failure_deletes_completed_uncommitted_indexes(self):
        shards = [
            (_FakeSplit([]), Range(0, 9)),
            (_FakeSplit([]), Range(10, 19)),
        ]
        index_file = types.SimpleNamespace(
            external_path='/index/completed.index',
            file_name='completed.index',
        )
        completed = CommitMessage(
            partition=(),
            bucket=0,
            new_files=[],
            index_adds=[types.SimpleNamespace(index_file=index_file)],
        )

        def build_shard(_split, row_range, *_args):
            if row_range.from_ == 0:
                return completed
            raise RuntimeError('injected shard failure')

        self.builder._build_generic_shard = Mock(side_effect=build_shard)
        with self.assertRaisesRegex(RuntimeError, 'injected shard failure'):
            self.builder._build_generic_index(shards, self.context, self._index_paths())

        self.builder._table.file_io.delete_quietly.assert_called_once_with(
            '/index/completed.index')


if __name__ == "__main__":
    unittest.main()
