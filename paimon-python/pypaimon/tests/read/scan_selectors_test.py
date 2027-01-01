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

"""Native planning coverage for Java time travel, postpone and scored DE reads."""

import json
from contextlib import ExitStack
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon.execution.python.manifest.index_manifest_file import IndexManifestFile
from pypaimon.table.source.plan import plan_snapshot_id
from pypaimon.tests.split_utils import split_bucket, split_ranges
from pypaimon.execution.python.read.predicate import evaluate
from pypaimon.tests.table_utils import python_table
from pypaimon.execution.native.rust_table import RustTable
from pypaimon import CatalogFactory, Schema
from pypaimon.globalindex.vector_search_result import DictBasedScoredIndexResult
from pypaimon.utils.range import Range
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.execution.python.write.file_store_write import FileStoreWrite


@pytest.fixture
def catalog(tmp_path):
    result = CatalogFactory.create({'warehouse': str(tmp_path)})
    result.create_database('default', True)
    return result


def create(catalog, schema, **kwargs):
    catalog.create_table('default.t', Schema.from_pyarrow_schema(schema, **kwargs), False)
    return catalog.get_table('default.t')


def write(table, rows, schema, *, compacted=False):
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.Table.from_pydict(
            {name: [row[name] for row in rows] for name in schema.names}, schema=schema))
        messages = writer.prepare_commit()
        if compacted:
            # A compaction-produced L1 file is eligible for the sorted index.
            file = messages[0].new_files[0]
            file.level, file.file_source = 1, 1
        commit.commit(messages)
        return messages
    finally:
        writer.close()
        commit.close()


def read(table, predicate=None, shard=None, limit=None, result=None, ranges=None):
    builder = table.new_read_builder()
    if predicate is not None:
        builder.with_filter(predicate)
    if limit is not None:
        builder.with_limit(limit)
    scan = builder.new_scan()
    if shard is not None:
        scan.with_shard(*shard)
    if result is not None:
        scan.with_global_index_result(result)
    if ranges is not None:
        scan.with_row_ranges(ranges)
    if isinstance(table, RustTable):
        with patch(
                'pypaimon.execution.python.read.scanner.file_scanner.FileScanner.scan',
                side_effect=AssertionError('native fallback')):
            plan = scan.plan()
    else:
        plan = scan.plan()
    if isinstance(table, RustTable):
        read_guard = patch(
            'pypaimon.execution.python.read.table_read.PythonTableRead._create_split_read',
            side_effect=AssertionError('expanded native read fell back'))
    else:
        read_guard = ExitStack()
    with read_guard:
        rows = builder.new_read().to_arrow(plan.splits()).to_pylist()
    return plan, rows


@pytest.mark.parametrize('version,expected', [('1', 1), ('base', 1), ('watermark-150', 2)])
def test_scan_version_resolves_java_selectors(catalog, version, expected):
    schema = pa.schema([('id', pa.int64())])
    table = create(catalog, schema)
    for snapshot, value in enumerate((1, 2), 1):
        write(table, [{'id': value}], schema)
        path = table.snapshot_manager().get_snapshot_path(snapshot)
        metadata = json.loads(table.file_io.read_file_utf8(path))
        metadata['watermark'] = snapshot * 100
        table.file_io.write_file(path, json.dumps(metadata), overwrite=True)
    table.create_tag('base', 1)
    plan, rows = read(table.copy({'scan.version': version}))
    assert plan_snapshot_id(plan) == expected
    assert sorted(row['id'] for row in rows) == list(range(1, expected + 1))
    # A numeric tag wins over the snapshot with the same name, as in Java.
    table.create_tag('2', 1)
    assert plan_snapshot_id(read(table.copy({'scan.version': '2'}))[0]) == 1


@pytest.mark.parametrize('options', [
    {'scan.version': 'missing'}, {'scan.version': 'watermark-invalid'},
    {'scan.version': '1', 'scan.timestamp-millis': '1'},
    {'scan.version': '1', 'incremental-between-timestamp': '1,2'},
])
def test_scan_version_rejects_invalid_or_conflicting_selectors(catalog, options):
    table = create(catalog, pa.schema([('id', pa.int64())]))
    with pytest.raises((ValueError, RuntimeError)):
        read(table.copy(options))


def test_postpone_reads_only_real_buckets(catalog):
    schema = pa.schema([('id', pa.int64()), ('p', pa.string()), ('v', pa.string())])
    table = create(catalog, schema, primary_keys=['id', 'p'], partition_keys=['p'], options={
        'bucket': '-2', 'source.split.target-size': '1 b', 'source.split.open-file-cost': '1 b'})
    writer = FileStoreWrite(python_table(table), 'postpone')
    rows = [{'id': 1, 'p': 'a', 'v': 'real'}, {'id': 2, 'p': 'a', 'v': 'pending'},
            {'id': 3, 'p': 'b', 'v': 'real'}, {'id': 4, 'p': 'b', 'v': 'pending'}]
    try:
        for row, bucket in zip(rows, (0, -1, 1, -1)):
            batch = pa.RecordBatch.from_pydict(
                {name: [row[name]] for name in schema.names}, schema=schema)
            writer.write((row['p'],), bucket, batch)
        commit = table.new_batch_write_builder().new_commit()
        try:
            commit.commit(writer.prepare_commit(1))
        finally:
            commit.close()
    finally:
        writer.close()
    pb = table.new_read_builder().new_predicate_builder()
    for predicate in (None, pb.equal('p', 'a'), pb.equal('id', 2), pb.equal('v', 'real')):
        for shard in (None, (0, 2), (1, 2)):
            for limit in (None, 1):
                plan, actual = read(table, predicate, shard, limit)
                expected = [row for row, bucket in zip(rows, (0, -1, 1, -1))
                            if bucket >= 0 and (shard is None or bucket % shard[1] == shard[0])
                            and (predicate is None or evaluate(
                                predicate, GenericRow(list(row.values()), table.fields)))]
                assert all(split_bucket(split) >= 0 for split in plan.splits())
                assert plan_snapshot_id(plan) == 1
                expected_count = min(len(expected), limit) if limit is not None else len(expected)
                assert len(actual) == expected_count
                assert all(row in expected for row in actual)
    assert read(table.copy({'scan.snapshot-id': '1'}))[1] == [rows[0], rows[2]]


@pytest.mark.parametrize('dv', [False, True])
def test_scored_de_preserves_score_mapping_and_selection(catalog, dv):
    schema = pa.schema([('id', pa.int64()), ('v', pa.string())])
    table = create(catalog, schema, options={
        'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true',
        'deletion-vectors.enabled': str(dv).lower(),
        'source.split.target-size': '1 b', 'source.split.open-file-cost': '1 b'})
    for start in (0, 3):
        write(table, [{'id': i, 'v': str(i)} for i in range(start, start + 3)], schema)
    if dv:
        builder = table.new_batch_write_builder()
        commit = builder.new_commit()
        try:
            commit.commit(builder.new_update().delete_by_row_id([1]))
        finally:
            commit.close()
    scores = {5: 0.9, 1: 0.2, 3: 0.5}
    result = DictBasedScoredIndexResult(scores)
    pb = table.new_read_builder().new_predicate_builder()
    for shard in (None, (0, 2), (1, 2)):
        for predicate in (None, pb.greater_than('id', 1)):
            plan, actual = read(table, predicate, shard, result=result)
            for split in plan.splits():
                ids = [i for r in split_ranges(split) for i in range(r.from_, r.to + 1)]
                # Java IndexedSplit stores float[], including when a Native
                # plan crosses the split wire format back into Python.
                expected_scores = [pa.scalar(scores[i], type=pa.float32()).as_py()
                                   if isinstance(table, RustTable) else scores[i] for i in ids]
                assert split.scores() == expected_scores
            python_rows = read(python_table(table), predicate, shard, result=result)[1]
            assert actual == python_rows
            assert all(row['id'] in scores and (not dv or row['id'] != 1) for row in actual)
            limited = read(table, predicate, shard, limit=1, result=result)[1]
            assert len(limited) == min(len(actual), 1)
            assert all(row in actual for row in limited)
    assert {row['id'] for row in read(table, result=result)[1]} == ({3, 5} if dv else {1, 3, 5})
    empty, rows = read(table, result=DictBasedScoredIndexResult({}))
    assert rows == [] and plan_snapshot_id(empty) == (3 if dv else 2)
    with pytest.raises(ValueError, match='mutually exclusive'):
        read(table, result=result, ranges=[Range(0, 0)])


def _pk_sorted_index(catalog, index_type, covered=True, bucket_index=True):
    from pypaimon.globalindex.global_index_meta import GlobalIndexMeta
    from pypaimon.execution.python.globalindex.bitmap.bitmap_index_writer import BitmapIndexWriter
    from pypaimon.index.index_file_meta import IndexFileMeta
    from pypaimon.execution.python.index.pk.primary_key_index_source_file import PrimaryKeyIndexSourceFile
    from pypaimon.execution.python.index.pk.primary_key_index_source_meta import PrimaryKeyIndexSourceMeta
    from pypaimon.execution.python.manifest.index_manifest_entry import IndexManifestEntry
    from pypaimon.execution.python.common.external_path_provider import IndexPathProvider
    from pypaimon.execution.python.globalindex.btree.btree_index_writer import BTreeIndexWriter
    from pypaimon.execution.python.globalindex.key_serializer import create_serializer

    schema = pa.schema([('id', pa.int64()), ('v', pa.int64()), ('pt', pa.string())])
    table = create(catalog, schema, primary_keys=['id', 'pt'], partition_keys=['pt'], options={
        'bucket': '1', 'file.format': 'parquet', f'pk-{index_type}.index.columns': 'v',
        'index-file-in-data-file-dir': str(bucket_index).lower()})
    message, = write(table, [
        {'id': i, 'v': v, 'pt': 'a/b%'} for i, v in enumerate([10, 20, 10], 1)
    ], schema, compacted=True)
    file = message.new_files[0]
    source_meta = PrimaryKeyIndexSourceMeta(1, [
        PrimaryKeyIndexSourceFile(file.file_name if covered else 'retired-file', 3)]).serialize()
    path, external = IndexPathProvider(table).new_bucket_index_path(message.partition, message.bucket, 'index')
    assert not external
    directory = path.rsplit('/', 1)[0]
    assert directory.endswith('/pt=a%2Fb%25/bucket-0' if bucket_index else '/index')
    field = table.field_dict['v']
    writer_type = BTreeIndexWriter if index_type == 'btree' else BitmapIndexWriter
    index_writer = writer_type(table.file_io, directory, create_serializer(field.type))
    for value, position in [(10, 0), (10, 2), (20, 1)]:
        index_writer.write(value, position)
    index, = index_writer.finish()
    payload = IndexFileMeta(
        index_type, index.file_name, table.file_io.get_file_size(directory + '/' + index.file_name), 3,
        global_index_meta=GlobalIndexMeta(0, 2, field.id, index_meta=index.meta, source_meta=source_meta))
    partition = GenericRow(list(message.partition), table.partition_keys_fields)
    entry = IndexManifestEntry(0, partition, message.bucket, payload)
    return table, schema, entry


@pytest.mark.parametrize('covered', [True, False])
@pytest.mark.parametrize('bucket_index', [True, False])
@pytest.mark.python_only
def test_python_pk_sorted_index_refines_splits_at_selected_snapshot(catalog, covered, bucket_index):
    from pypaimon.table.source.indexed_split import IndexedSplit

    table, schema, entry = _pk_sorted_index(catalog, 'btree', covered, bucket_index)
    write(table, [{'id': 2, 'v': 99, 'pt': 'a/b%'}], schema)
    predicate = table.new_read_builder().new_predicate_builder().equal('v', 20)
    with patch.object(IndexManifestFile, 'read_snapshot',
                      return_value=[entry]) as scan_index, \
            patch('pypaimon.execution.python.read.split_read.RowIdFilterRecordBatchReader',
                  side_effect=AssertionError('Parquet must read physical ranges directly')):
        plan, rows = read(table.copy({'scan.version': '1'}), predicate)
    assert rows == [{'id': 2, 'v': 20, 'pt': 'a/b%'}]
    assert plan_snapshot_id(plan) == 1
    assert scan_index.call_args[0][0].id == 1
    assert any(isinstance(split, IndexedSplit) for split in plan.splits()) == covered
    # The latest snapshot includes a newer version. Index pruning must not
    # resurrect the old matching version from a merge-required split.
    with patch.object(IndexManifestFile, 'read_snapshot', return_value=[entry]):
        assert read(python_table(table), predicate)[1] == []


@pytest.mark.python_only
@pytest.mark.parametrize('index_type', ['btree', 'bitmap'])
def test_pk_sorted_index_does_not_truncate_integer_comparisons(catalog, index_type):
    from decimal import Decimal
    from pypaimon.table.source.indexed_split import IndexedSplit

    table, _, entry = _pk_sorted_index(catalog, index_type)
    pb = table.new_read_builder().new_predicate_builder()
    with patch.object(IndexManifestFile, 'read_snapshot', return_value=[entry]):
        plan, rows = read(table, pb.equal('v', 20))
        assert isinstance(plan.splits()[0], IndexedSplit)
        assert [row['id'] for row in rows] == [2]
        for predicate in (pb.less_than('v', 20.5), pb.not_equal('v', Decimal('20.5'))):
            plan, rows = read(table, predicate)
            assert [row['id'] for row in rows] == [1, 2, 3]
            assert not any(isinstance(split, IndexedSplit) for split in plan.splits())


@pytest.mark.python_only
def test_pk_full_text_only_skips_sorted_index_planning(catalog):
    schema = pa.schema([('id', pa.int64()), ('v', pa.string())])
    table = create(catalog, schema, primary_keys=['id'], options={
        'bucket': '1', 'pk-full-text.index.columns': 'v'})
    write(table, [{'id': 1, 'v': 'one'}], schema, compacted=True)
    predicate = table.new_read_builder().new_predicate_builder().equal('v', 'one')
    with patch.object(IndexManifestFile, 'read_snapshot',
                      side_effect=AssertionError('no scalar indexes')):
        plan, rows = read(table, predicate)
    assert plan.splits()[0].raw_convertible
    assert rows == [{'id': 1, 'v': 'one'}]


def test_scored_result_requires_a_score_for_each_selected_row(catalog):
    from pypaimon.globalindex.global_index_result import GlobalIndexResult
    from pypaimon.globalindex.vector_search_result import ScoredGlobalIndexResult
    schema = pa.schema([('id', pa.int64())])
    table = create(catalog, schema, options={
        'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true'})
    write(table, [{'id': 1}], schema)
    result = ScoredGlobalIndexResult.create(
        GlobalIndexResult.from_range(Range(0, 0)).results(), lambda _: None)
    builder = table.new_read_builder()
    with pytest.raises(ValueError, match='score'):
        builder.new_scan().with_global_index_result(result).plan()


@pytest.mark.parametrize('version', ['1', 'before-drop'])
def test_scan_version_restores_historical_schema(catalog, version):
    from pypaimon.schema.schema_change import SchemaChange
    schema = pa.schema([('id', pa.int64()), ('old_value', pa.string())])
    table = create(catalog, schema)
    write(table, [{'id': 1, 'old_value': 'historic'}], schema)
    table.create_tag('before-drop', 1)
    catalog.alter_table('default.t', [SchemaChange.drop_column('old_value')], False)
    table = catalog.get_table('default.t')
    historical = table.copy({'scan.version': version})
    assert historical.field_names == ['id', 'old_value']
    plan, rows = read(historical)
    assert plan_snapshot_id(plan) == 1
    assert rows == [{'id': 1, 'old_value': 'historic'}]
    assert table.field_names == ['id']


@pytest.mark.parametrize('version,key', [('1', 'scan.snapshot-id'), ('before', 'scan.tag-name')])
def test_scan_version_overwrites_same_selector(catalog, version, key):
    schema = pa.schema([('id', pa.int64())])
    table = create(catalog, schema)
    write(table, [{'id': 1}], schema)
    table.create_tag('before', 1)
    selected = table.copy({'scan.version': version, key: 'invalid-overridden-value'})
    assert read(selected)[1] == [{'id': 1}]
    assert selected.options.to_map()[key] == 'invalid-overridden-value'
