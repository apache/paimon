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

import os
import shutil
import tempfile
import unittest

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pypaimon import CatalogFactory
from pypaimon import Schema
from pypaimon.common.predicate import Predicate
from pypaimon.tests.split_utils import python_split
from pypaimon.table.source.split import Split, split_files, split_partition
from pypaimon.tests.commit_utils import python_messages
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.execution.python.read.predicate import predicate_to_arrow
from pypaimon.execution.python.write.table_delete import PythonTableDeleteByRowId
from pypaimon.execution.python.read.push_down import remove_row_id_filter, trim_predicate_by_fields
from pypaimon.schema.data_types import AtomicType, DataField


@pytest.mark.execution_defaults
@pytest.mark.parametrize('mode', ['append', 'pk', 'evolution'])
def test_array_predicate_read(tmp_path, mode, monkeypatch):
    from functools import partial

    monkeypatch.setattr(pq, 'write_table', partial(pq.write_table, use_compliant_nested_type=True))

    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('db', False)
    schema = pa.schema([('id', pa.int64()), ('ids', pa.list_(pa.int32())), ('marker', pa.int32())])
    options = {'file.format': 'parquet', 'bucket': '1' if mode == 'pk' else '-1'}
    if mode == 'evolution':
        options.update({'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'})
    catalog.create_table('db.t', Schema.from_pyarrow_schema(
        schema, partition_keys=['marker'] if mode == 'append' else [],
        primary_keys=['id'] if mode == 'pk' else [], options=options), False)
    table = catalog.get_table('db.t')

    def write(rows, columns=None):
        wb = table.new_batch_write_builder()
        writer, commit = wb.new_write(), wb.new_commit()
        try:
            if columns:
                writer.with_write_type(columns)
            writer.write_arrow(rows)
            messages = python_messages(writer.prepare_commit())
            if columns:
                for message in messages:
                    for file in message.new_files:
                        file.first_row_id = 0
            commit.commit(messages)
        finally:
            writer.close()
            commit.close()

    data = pa.Table.from_pydict({'id': [1, 2, 3, 4, 5], 'ids': [None, [], [42, None], [7, 42, 42], [7]],
                                 'marker': [0, 0, 1, 1, 1]}, schema=schema)
    write(data.slice(0, 2))
    write(data.slice(2))
    if mode == 'pk':
        write(data.slice(0, 2))  # overlapping keys require a real merge
    if mode == 'evolution':
        write(pa.Table.from_arrays([pa.array([1, 1], type=pa.int32())], names=['marker']), ['marker'])

    pb = table.new_read_builder().new_predicate_builder()

    def check(predicate, expected, limit=None):
        builder = table.new_read_builder().with_filter(predicate).with_projection(['id'])
        if limit is not None:
            builder.with_limit(limit)
        splits = builder.new_scan().plan().splits()
        if limit is not None and mode == 'append':
            assert len(splits) == 2
        read = builder.new_read()
        assert sorted(read.to_arrow(splits)['id'].to_pylist()) == expected
        assert sorted(row.get_field(0) for row in read.to_iterator(splits)) == expected

    check(pb.array_contains('ids', 42), [3, 4])
    check(pb.arrays_overlap('ids', [7, 99]), [4, 5])
    check(pb.array_contains_all('ids', [42, 7, 42]), [4], limit=1)
    check(pb.array_contains_all('ids', []), [2, 3, 4, 5])
    check(pb.arrays_overlap('ids', [None, 42]), [3, 4])
    check(pb.array_contains_all('ids', [42, None]), [])
    check(pb.or_predicates([pb.equal('id', 1), pb.array_contains('ids', 7)]), [1, 4, 5])
    if mode == 'evolution':
        write(pa.Table.from_arrays([pa.array([[9], [42]], type=pa.list_(pa.int32()))], names=['ids']), ['ids'])
        check(pb.array_contains('ids', 42), [2, 3, 4])
    if mode == 'pk':
        write(pa.Table.from_pydict({'id': [3], 'ids': [[9]], 'marker': [1]}, schema=schema))
        check(pb.array_contains('ids', 42), [4])


def test_array_predicate_nested_pk_rows(tmp_path, monkeypatch):
    from datetime import date
    from decimal import Decimal
    from functools import partial

    monkeypatch.setattr(pq, 'write_table', partial(pq.write_table, use_compliant_nested_type=True))
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('db', False)
    schema = pa.schema([('id', pa.int64()), ('label', pa.string()),
                        ('nested', pa.struct([('tags', pa.list_(pa.string()))])),
                        ('attrs', pa.map_(pa.string(), pa.int32())),
                        ('amounts', pa.list_(pa.decimal128(30, 4))), ('dates', pa.list_(pa.date32()))])
    catalog.create_table('db.t', Schema.from_pyarrow_schema(schema, primary_keys=['id'], options={
        'bucket': '1', 'file.format': 'parquet'}), False)
    table = catalog.get_table('db.t')
    data = pa.Table.from_pydict({'id': [1, 2], 'label': ['first', 'second'],
                                 'nested': [{'tags': ['vip']}, {'tags': ['trial']}],
                                 'attrs': [[('tier', 3)], None],
                                 'amounts': [[Decimal('99999999999999999999.4321')], []],
                                 'dates': [[0, 1], None]}, schema=schema)
    for _ in range(2):
        wb = table.new_batch_write_builder()
        writer, commit = wb.new_write(), wb.new_commit()
        try:
            writer.write_arrow(data)
            commit.commit(writer.prepare_commit())
        finally:
            writer.close()
            commit.close()

    builder = table.new_read_builder().with_projection(['id', 'nested.tags', 'attrs'])
    pb = builder.new_predicate_builder()
    builder.with_filter(pb.array_contains('nested_tags', 'vip'))
    splits = builder.new_scan().plan().splits()
    rows = [(r.get_field(0), r.get_field(1), r.get_field(2)) for r in builder.new_read().to_iterator(splits)]
    assert rows == [(1, ['vip'], [{'key': 'tier', 'value': 3}])]
    pb = table.new_read_builder().new_predicate_builder()
    for pred in [pb.array_contains('dates', date(1970, 1, 1)),
                 pb.or_predicates([pb.array_contains('amounts', Decimal('99999999999999999999.4321')),
                                   pb.contains('label', 'third')])]:
        builder = table.new_read_builder().with_filter(pred).with_projection(['id'])
        splits = builder.new_scan().plan().splits()
        assert builder.new_read().to_arrow(splits)['id'].to_pylist() == [1]


@pytest.mark.parametrize('mode', ['append', 'pk-raw', 'pk-merge', 'first-row'])
@pytest.mark.parametrize('batch_size', [1, 1024])
def test_predicate_preserves_deletion_vector_positions(tmp_path, mode, batch_size):
    from dataclasses import replace
    from pypaimon.execution.python.deletionvectors.bitmap_deletion_vector import BitmapDeletionVector
    from pypaimon.table.row.generic_row import GenericRow
    from pypaimon.execution.common.commit_message import CommitMessage

    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', False)
    options = {'file.format': 'parquet', 'deletion-vectors.enabled': 'true', 'write-only': 'true',
               'deletion-vectors.merge-on-read': 'true', 'read.batch-size': str(batch_size)}
    if mode != 'append':
        options['bucket'] = '1'
    if mode == 'first-row':
        options.update({'merge-engine': 'first-row', 'pk-clustering-override': 'true',
                        'clustering.columns': 'id'})
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int64())]), options=options,
        primary_keys=[] if mode == 'append' else ['id']), False)
    table = catalog.get_table('default.t')
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.Table.from_pydict({'id': [0, 1, 2]}))
        messages = python_messages(writer.prepare_commit())
        if mode == 'pk-raw':
            for message in messages:
                message.new_files = [replace(file, level=1) for file in message.new_files]
        commit.commit(messages)
    finally:
        writer.close()
        commit.close()
    vector = BitmapDeletionVector()
    vector.delete(1)
    entry = PythonTableDeleteByRowId(table)._write_deletion_vector_index(
        GenericRow([], []), messages[0].bucket, {messages[0].new_files[0].file_name: vector})
    commit = builder.new_commit()
    try:
        commit.commit([CommitMessage(partition=(), bucket=messages[0].bucket,
                                     new_files=[], index_adds=[entry])])
    finally:
        commit.close()
    for id_, expected in [(0, [0]), (1, []), (2, [2])]:
        read = table.new_read_builder()
        read.with_filter(read.new_predicate_builder().equal('id', id_))
        splits = read.new_scan().plan().splits()
        if mode in ('pk-merge', 'first-row'):
            # A single unique L0 file can be planned raw; exercise the merge
            # reader explicitly as overlapping runs and PK indexes do.
            splits = [python_split(s) for s in splits]
            for split in splits:
                split.raw_convertible = False
        assert read.new_read().to_arrow(splits).column('id').to_pylist() == expected
    if mode != 'append':
        from copy import copy
        from pypaimon.table.source.indexed_split import IndexedSplit
        from pypaimon.utils.range import Range

        # PK indexes select physical positions in one source file. Exercise
        # range filtering both with and without a DV, including a deleted hit.
        original = table.new_read_builder().new_scan().plan().splits()[0]
        for with_dv in (False, True):
            split = copy(python_split(original))
            split.raw_convertible = False
            if not with_dv:
                split.data_deletion_files = None
            for start, end in ((1, 1), (2, 2), (1, 2)):
                indexed = IndexedSplit(split, [Range(start, end)])
                for id_ in (1, 2):
                    read = table.new_read_builder()
                    read.with_filter(read.new_predicate_builder().equal('id', id_))
                    expected = [id_] if start <= id_ <= end and (not with_dv or id_ != 1) else []
                    assert read.new_read().to_arrow([indexed]).column('id').to_pylist() == expected


def _write_timestamp_table(tmp_path, monkeypatch, data, native):
    from functools import partial

    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': native})
    catalog.create_database('default', False)
    catalog.create_table('default.t', Schema.from_pyarrow_schema(data.schema, options={
        'file.format': 'parquet',
    }), False)
    table = catalog.get_table('default.t')
    # Arrow 6 defaults to Parquet 1.0, which cannot store these nanosecond values.
    monkeypatch.setattr(pq, 'write_table', partial(pq.write_table, version='2.6'))
    write = table.new_batch_write_builder()
    writer, commit = write.new_write(), write.new_commit()
    try:
        writer.write_arrow(data)
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    return table


@pytest.fixture(params=['none', 'full'])
def scalar_predicate_table(tmp_path, monkeypatch, request):
    from decimal import Decimal
    from functools import partial

    data = pa.table({
        'id': pa.array([1, 2, 3], type=pa.int32()), 'name': ['hit'] * 3,
        'amount': [Decimal('1.10'), Decimal('2.20'), Decimal('3.30')],
        'ts': pa.array([1000, 1001, 1002], type=pa.timestamp('ns')),
        'ts_s': pa.array([1, 2, 3], type=pa.timestamp('s')),
        'tm': pa.array([0, 1000, 2000], type=pa.time32('ms')),
    })
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('db', False)
    catalog.create_table('db.t', Schema.from_pyarrow_schema(data.schema, options={
        'bucket': '-1', 'file.format': 'parquet', 'metadata.stats-mode': request.param,
    }), False)
    table = catalog.get_table('db.t')
    monkeypatch.setattr(pq, 'write_table', partial(pq.write_table, version='2.6'))
    for batch in (data.slice(0, 2), data.slice(2)):
        builder = table.new_batch_write_builder()
        writer, commit = builder.new_write(), builder.new_commit()
        try:
            writer.write_arrow(batch)
            commit.commit(writer.prepare_commit())
        finally:
            writer.close()
            commit.close()
    return table, data, request.param


@pytest.mark.parametrize('row_filter', [False, True])
@pytest.mark.python_only
def test_read_arrow_scalar_literals(scalar_predicate_table, row_filter):
    table, data, stats = scalar_predicate_table
    pb = table.new_read_builder().new_predicate_builder()
    scalar = data.column('id')[1]
    null = pa.scalar(None, type=pa.int32())
    equal = pb.equal('id', scalar)
    after_midnight = pa.scalar(1, type=pa.time64('ns'))
    for predicate, expected in [
        (equal, [2]), (pb.equal('id', 2), [2]),
        (pb.equal('amount', data.column('amount')[1]), [2]),
        (pb.or_predicates([pb.less_than('id', scalar), equal]), [1, 2]),
        (pb.is_in('id', [null, scalar]), [2]), (pb.is_not_in('id', [null, scalar]), []),
        (pb.between('id', scalar, 3), [2, 3]), (pb.not_between('id', 1, scalar), [3]),
        (pb.greater_or_equal('tm', data.column('tm')[1]), [2, 3]),
        (pb.equal('tm', after_midnight), []),
        (pb.greater_or_equal('tm', after_midnight), [2, 3]),
        (pb.is_in('tm', [after_midnight, data.column('tm')[1]]), [2]),
        (pb.is_not_in('tm', [after_midnight, None]), []),
        (pb.or_predicates([equal, pb.is_not_in('tm', [after_midnight, None])]), [2]),
        (pb.between('tm', after_midnight, data.column('tm')[1]), [2]),
    ]:
        if row_filter:
            predicate = pb.and_predicates([predicate, pb.contains('name', pa.scalar('hit'))])
        read = table.new_read_builder().with_filter(predicate).with_projection(['id'])
        splits = read.new_scan().plan().splits()
        if expected == [2]:
            assert sum(len(split_files(split)) for split in splits) == (1 if stats == 'full' else 2)
        assert read.new_read().to_arrow(splits).column('id').to_pylist() == expected
        assert [row.get_field(0) for row in read.new_read().to_iterator(splits)] == expected
    assert equal.literals[0] is scalar


@pytest.mark.parametrize('row_filter', [False, True])
@pytest.mark.python_only
def test_read_timestamp_scalar_literals(scalar_predicate_table, row_filter):
    table, data, stats = scalar_predicate_table
    pb = table.new_read_builder().new_predicate_builder()
    instant = data.column('ts')[1]
    second = data.column('ts_s')[0]
    earliest = pa.DictionaryArray.from_arrays(
        pa.array([0]), pa.array([-(2 ** 63)], type=pa.timestamp('ns')))[0]
    for predicate, expected in [
        (pb.equal('ts', instant), [2]), (pb.greater_or_equal('ts', instant), [2, 3]),
        (pb.is_in('ts', [instant, pa.scalar(1, type=pa.timestamp('us'))]), [1, 2]),
        (pb.is_in('ts', [instant, pa.scalar(1000, type=pa.timestamp('ns', 'UTC'))]), [2]),
        (pb.greater_than('ts', earliest), [1, 2, 3]),
        (pb.between('ts', instant, data.column('ts')[2]), [2, 3]),
        (pb.equal('ts_s', second), [1]), (pb.greater_than('ts_s', second), [2, 3]),
        (pb.is_in('ts_s', [second]), [1]),
        (pb.is_not_in('ts_s', [second]), [2, 3]),
        (pb.less_than('ts_s', pa.scalar(1001, type=pa.timestamp('ms'))), [1]),
        (pb.less_than('ts_s', pa.scalar(2 ** 63 - 1, type=pa.timestamp('s'))), [1, 2, 3]),
    ]:
        if row_filter:
            predicate = pb.and_predicates([predicate, pb.contains('name', 'hit')])
        read = table.new_read_builder().with_filter(predicate).with_projection(['id'])
        splits = read.new_scan().plan().splits()
        if expected == [2] and stats == 'full':
            assert sum(len(split_files(split)) for split in splits) == 1
        assert read.new_read().to_arrow(splits).column('id').to_pylist() == expected
        assert [row.get_field(0) for row in read.new_read().to_iterator(splits)] == expected


def test_timestamp_scalar_prunes_parquet_row_groups(scalar_predicate_table):
    import pyarrow.dataset as ds

    table, data, _ = scalar_predicate_table
    read = table.new_read_builder()
    files = [f.physical_path() for split in read.new_scan().plan().splits() for f in split_files(split)]
    assert len(files) == 2
    read.with_filter(read.new_predicate_builder().equal('ts', data.column('ts')[2]))
    expr = predicate_to_arrow(read._predicate, data.schema)
    fragments = ds.dataset(files, format='parquet').get_fragments()
    assert sum(len(f.split_by_row_group(filter=expr)) for f in fragments) == 1


@pytest.mark.execution_defaults
@pytest.mark.parametrize('unit,edge', [('ns', -(2 ** 63)), ('ms', 253402300800000)])  # Minimum ns and year 10000.
def test_array_timestamp_ticks(tmp_path, monkeypatch, unit, edge):
    timestamp = pa.timestamp(unit)
    times = pa.array([[edge, None], [0], [1], [None], None, []], type=pa.list_(timestamp))
    data = pa.Table.from_arrays([pa.array(range(len(times))), times], names=['id', 'times'])
    table = _write_timestamp_table(tmp_path, monkeypatch, data, native=False)
    read = table.new_read_builder()
    stored = read.new_read().to_arrow(read.new_scan().plan().splits())
    assert stored.column('times').combine_chunks().flatten().cast(pa.int64()).to_pylist() == [edge, None, 0, 1, None]

    pb = read.new_predicate_builder()
    for literal, expected in [
        (pa.scalar(0, type=timestamp), [1]),
        (pa.scalar(edge, type=timestamp), [0]),
        (pa.scalar(1, type=pa.timestamp('ns')), [2] if unit == 'ns' else []),
        (pa.scalar(1000, type=pa.timestamp('us')), [2] if unit == 'ms' else []),
    ]:
        for predicate in (pb.array_contains('times', literal), pb.arrays_overlap('times', [None, literal]),
                          pb.array_contains_all('times', [literal])):
            read = table.new_read_builder().with_filter(predicate).with_projection(['id'])
            splits = read.new_scan().plan().splits()
            assert read.new_read().to_arrow(splits).column('id').to_pylist() == expected


@pytest.mark.execution_defaults
@pytest.mark.parametrize('native', [False, True])
def test_like_preserves_nanosecond_filter_results(tmp_path, monkeypatch, native):
    import pandas as pd
    import pyarrow.compute as pc

    if native:
        pytest.importorskip('pypaimon_rust')
    start = pd.Timestamp('2026-01-01').value
    data = pa.Table.from_arrays([
        pa.array([1, 2, 3, 4]), pa.array(['keep', 'keep', 'drop', 'keep']),
        pa.array([start, start + 1, start + 1, None], type=pa.timestamp('ns')),
    ], names=['id', 'name', 'ts'])
    table = _write_timestamp_table(tmp_path, monkeypatch, data, native)

    for pattern in ('keep', 'k%p'):
        for offset, expected in ((0, [1]), (1, [2])):
            instant = pd.Timestamp(start + offset, unit='ns')
            reference = data.filter(pc.and_(pc.equal(data['name'], 'keep'),
                                            pc.equal(data['ts'], pa.scalar(instant, type=pa.timestamp('ns')))))
            assert reference.column('id').to_pylist() == expected
            for projection in (['id'], ['ts', 'id']):
                read = table.new_read_builder()
                pb = read.new_predicate_builder()
                read.with_filter(pb.and_predicates([pb.like('name', pattern), pb.equal('ts', instant)]))
                read.with_projection(projection)
                splits = read.new_scan().plan().splits()
                result = read.new_read().to_arrow(splits)
                assert result.column('id').to_pylist() == expected
                if 'ts' in projection:
                    assert result.column('ts').cast(pa.int64()).to_pylist() == [start + offset]
                assert [row.get_field(projection.index('id'))
                        for row in read.new_read().to_iterator(splits)] == expected


@pytest.mark.execution_defaults
@pytest.mark.parametrize('method,expected', [('equal', [2]), ('greater_than', [3, 4])])
def test_timestamp_literal_with_full_nanoseconds(tmp_path, monkeypatch, method, expected):
    from datetime import datetime, timezone

    class FullNanosecondDatetime(datetime):
        # Proto Plus exposes the full fraction of the second in this attribute.
        nanosecond = 123456789

    literal = FullNanosecondDatetime(1970, 1, 1, microsecond=123456, tzinfo=timezone.utc)
    data = pa.Table.from_pydict({
        'id': [1, 2, 3, 4], 'name': ['keep'] * 4,
        'ts': pa.array([123456000, 123456789, 123456790, 246912789], type=pa.timestamp('ns', tz='UTC')),
    })
    table = _write_timestamp_table(tmp_path, monkeypatch, data, native=False)
    read = table.new_read_builder()
    pb = read.new_predicate_builder()
    read.with_filter(pb.and_predicates([pb.like('name', 'k%p'), getattr(pb, method)('ts', literal)]))
    read.with_projection(['id'])
    splits = read.new_scan().plan().splits()
    assert read.new_read().to_arrow(splits).column('id').to_pylist() == expected
    assert [row.get_field(0) for row in read.new_read().to_iterator(splits)] == expected


def _read_timestamp_filter(table, method, literals, row_filter):
    read = table.new_read_builder()
    pb = read.new_predicate_builder()
    predicate = Predicate(method, 1, 'ts', literals)
    if row_filter:
        # LIKE cannot be pushed down, so the reader evaluates this row by row.
        predicate = pb.and_predicates([predicate, pb.like('name', 'k%p')])
    read.with_filter(predicate).with_projection(['id'])
    splits = read.new_scan().plan().splits()
    ids = read.new_read().to_arrow(splits).column('id').to_pylist()
    assert [row.get_field(0) for row in read.new_read().to_iterator(splits)] == ids
    return ids


@pytest.mark.parametrize('row_filter', [False, True])
@pytest.mark.parametrize('unit', ['s', 'ms', 'us', 'ns'])
def test_timestamp_ltz_literal_in_other_timezone(tmp_path, monkeypatch, unit, row_filter):
    from datetime import datetime, timedelta, timezone

    import pandas as pd
    from dateutil.tz import gettz

    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    second = timedelta(seconds=1)
    data = pa.Table.from_pydict({
        'id': [1, 2, 3, 4], 'ts': [start, start + second, start + 2 * second, None], 'name': ['keep'] * 4,
    }, schema=pa.schema([('id', pa.int64()), ('ts', pa.timestamp(unit, tz='UTC')), ('name', pa.string())]))
    table = _write_timestamp_table(tmp_path, monkeypatch, data, native=False)
    # London has no offset in January, but its name still differs from UTC.
    for tz in (timezone.utc, timezone(timedelta(hours=8)), gettz('America/New_York'), gettz('Europe/London')):
        for convert in (lambda value: value, pd.Timestamp):
            low = convert(start.astimezone(tz))
            middle = convert((start + second).astimezone(tz))
            between_rows = convert((start + second / 2).astimezone(tz))
            for method, literals, expected in [
                ('equal', [middle], [2]), ('equal', [between_rows], []), ('equal', [None], []),
                ('notEqual', [middle], [1, 3]), ('notEqual', [between_rows], [1, 2, 3]),
                ('lessThan', [middle], [1]), ('lessThan', [between_rows], [1]),
                ('lessOrEqual', [middle], [1, 2]), ('greaterThan', [middle], [3]),
                ('greaterOrEqual', [middle], [2, 3]), ('greaterOrEqual', [between_rows], [2, 3]),
                ('in', [middle, between_rows, None], [2]), ('in', [between_rows], []),
                ('notIn', [middle, between_rows], [1, 3]), ('notIn', [middle, None], []),
                ('between', [low, middle], [1, 2]), ('between', [between_rows, middle], [2]),
                ('between', [low, None], []), ('notBetween', [low, middle], [3]),
            ]:
                assert _read_timestamp_filter(table, method, literals, row_filter) == expected, (tz, method, literals)


@pytest.mark.parametrize('unit,literal_ns', [('ns', 1001), ('ms', 10 ** 6 + 1)])
def test_timestamp_ltz_nanosecond_literal_in_other_timezone(tmp_path, monkeypatch, unit, literal_ns):
    import pandas as pd

    data = pa.Table.from_pydict({
        'id': [1, 2, 3], 'ts': pa.array([0, 1, 1002], type=pa.timestamp(unit, tz='UTC')), 'name': ['keep'] * 3,
    })
    table = _write_timestamp_table(tmp_path, monkeypatch, data, native=False)
    literal = pd.Timestamp(literal_ns, unit='ns', tz='UTC').tz_convert('Asia/Shanghai')
    for row_filter in (False, True):
        assert _read_timestamp_filter(table, 'lessThan', [literal], row_filter) == [1, 2]


@pytest.mark.parametrize('method,expected', [('equal', [2]), ('greaterOrEqual', [2, 3]), ('in', [2])])
def test_timestamp_ltz_literal_with_finer_file_unit(method, expected):
    import pyarrow.dataset as ds
    from datetime import datetime, timedelta, timezone

    # ORC files store a microsecond column in nanoseconds.
    column = pa.schema([('id', pa.int64()), ('ts', pa.timestamp('us', tz='UTC'))])
    file = pa.table({'id': [1, 2, 3], 'ts': pa.array([0, 1000, 2000], type=pa.timestamp('ns', tz='UTC'))})
    literal = datetime(1970, 1, 1, 8, microsecond=1, tzinfo=timezone(timedelta(hours=8)))
    expression = predicate_to_arrow(Predicate(method, 1, 'ts', [literal]), column)
    assert ds.dataset(file).to_table(filter=expression).column('id').to_pylist() == expected


# The nanosecond comparison reads integer ticks in the file's unit (ns for ORC), but scales
# the literal to the column's unit (us here), so 1001 ns is compared as 1.001 ticks.
_orc_nanosecond_literal = pytest.mark.xfail(
    strict=True, raises=AssertionError, reason='Nanosecond literals ignore a file unit finer than the column unit')


@pytest.mark.skipif(int(pa.__version__.split('.')[0]) < 12, reason='Requires ORC timestamps with a timezone')
@pytest.mark.parametrize('literal_ns,method,expected', [
    (1000, 'lessThan', [1]),
    (1000, 'greaterOrEqual', [2, 3]),
    pytest.param(1001, 'lessThan', [1, 2], marks=_orc_nanosecond_literal),
    pytest.param(1001, 'greaterOrEqual', [3], marks=_orc_nanosecond_literal),
])
def test_timestamp_ltz_literal_in_other_timezone_on_orc_file(tmp_path, literal_ns, method, expected):
    import pandas as pd
    import pyarrow.dataset as ds
    import pyarrow.orc as orc

    column = pa.schema([('id', pa.int64()), ('ts', pa.timestamp('us', tz='UTC'))])
    path = str(tmp_path / 'data.orc')
    orc.write_table(pa.table({'id': [1, 2, 3], 'ts': [0, 1, 2]}, schema=column), path)
    dataset = ds.dataset(path, format='orc')
    literal = pd.Timestamp(literal_ns, unit='ns', tz='UTC').tz_convert('Asia/Shanghai')
    expression = predicate_to_arrow(Predicate(method, 1, 'ts', [literal]), column)
    assert dataset.to_table(filter=expression).column('id').to_pylist() == expected


@pytest.mark.parametrize('column_tz', [None, 'UTC'])
def test_timestamp_filter_rejects_mixed_timezone_awareness(column_tz):
    import pyarrow.dataset as ds
    from datetime import datetime, timedelta, timezone

    data = pa.table({'ts': pa.array([0], type=pa.timestamp('ms', tz=column_tz))})
    literal = datetime(1970, 1, 1, tzinfo=None if column_tz else timezone(timedelta(hours=8)))
    expression = predicate_to_arrow(Predicate('equal', 0, 'ts', [literal]), data.schema)
    with pytest.raises((pa.ArrowInvalid, NotImplementedError)):
        ds.dataset(data).to_table(filter=expression)


@pytest.mark.execution_defaults
def test_like_with_fixed_offset_datetime(tmp_path, monkeypatch):
    from datetime import datetime, timedelta, tzinfo

    class FixedOffset(tzinfo):
        def utcoffset(self, dt):
            return timedelta(hours=8)

        def tzname(self, dt):
            return '+08:00'

    data = pa.Table.from_pydict({
        'id': [1, 2, 3], 'name': ['keep'] * 3,
        'ts': pa.array([0, 0, 1], type=pa.timestamp('us', tz='UTC')),
    })
    table = _write_timestamp_table(tmp_path, monkeypatch, data, native=False)
    literal = datetime(1970, 1, 1, 8, tzinfo=FixedOffset())
    for combine, expected in ((PredicateBuilder.and_predicates, [1, 2]),
                              (PredicateBuilder.or_predicates, [1, 2, 3])):
        read = table.new_read_builder()
        pb = read.new_predicate_builder()
        read.with_filter(combine([pb.like('name', 'k%p'), pb.equal('ts', literal)]))
        read.with_projection(['id'])
        splits = read.new_scan().plan().splits()
        assert read.new_read().to_arrow(splits).column('id').to_pylist() == expected
        assert [row.get_field(0) for row in read.new_read().to_iterator(splits)] == expected


class ReaderPredicateTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tempdir = tempfile.mkdtemp()
        cls.warehouse = os.path.join(cls.tempdir, 'warehouse')
        cls.catalog = CatalogFactory.create({
            'warehouse': cls.warehouse
        })
        cls.catalog.create_database('default', False)

        cls.pa_schema = pa.schema([
            ('a', pa.int64()),
            ('pt', pa.int64())
        ])
        schema = Schema.from_pyarrow_schema(cls.pa_schema, partition_keys=['pt'])
        cls.catalog.create_table('default.test_reader_predicate', schema, False)
        cls.table = cls.catalog.get_table('default.test_reader_predicate')

        data1 = pa.Table.from_pydict({
            'a': [1, 2],
            'pt': [1001, 1002]}, schema=cls.pa_schema)
        write_builder = cls.table.new_batch_write_builder()
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        table_write.write_arrow(data1)
        table_commit.commit(table_write.prepare_commit())
        table_write.close()
        table_commit.close()

        data2 = pa.Table.from_pydict({
            'a': [3, 4],
            'pt': [1003, 1004]}, schema=cls.pa_schema)
        write_builder = cls.table.new_batch_write_builder()
        table_write = write_builder.new_write()
        table_commit = write_builder.new_commit()
        table_write.write_arrow(data2)
        table_commit.commit(table_write.prepare_commit())
        table_write.close()
        table_commit.close()

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tempdir, ignore_errors=True)

    def test_partition_predicate(self):
        predicate_builder = self.table.new_read_builder().new_predicate_builder()
        predicate = predicate_builder.equal('pt', 1003)
        read_builder = self.table.new_read_builder()
        read_builder.with_filter(predicate)
        splits: list[Split] = read_builder.new_scan().plan().splits()
        self.assertEqual(len(splits), 1)
        self.assertEqual(split_partition(splits[0]).to_dict().get("pt"), 1003)

    @pytest.mark.python_only
    def test_arrow_scalar_partition_filter(self):
        pb = self.table.new_read_builder().new_predicate_builder()
        scalar = pa.scalar(1003)
        predicate = pb.equal('pt', scalar)
        for method in ('with_filter', 'with_partition_filter'):
            read = self.table.new_read_builder()
            getattr(read, method)(predicate)
            splits = read.new_scan().plan().splits()
            self.assertEqual([split_partition(s).to_dict()['pt'] for s in splits], [1003])
            self.assertEqual(read.new_read().to_arrow(splits).column('a').to_pylist(), [3])
        self.assertIs(predicate.literals[0], scalar)

        stream = self.table.new_stream_read_builder().with_filter(predicate)
        scan = stream.new_streaming_scan()
        try:
            splits = scan.plan().splits()
            self.assertEqual(stream.new_read().to_arrow(splits).column('a').to_pylist(), [3])
        finally:
            scan.close()

    def test_trim_predicate(self):
        predicate_builder = self.table.new_read_builder().new_predicate_builder()
        p1 = predicate_builder.between('pt', 1002, 1003)
        p2 = predicate_builder.and_predicates([predicate_builder.equal('pt', 1003), predicate_builder.equal('a', 3)])
        predicate = predicate_builder.and_predicates([p1, p2])
        pred = trim_predicate_by_fields(predicate, self.table.partition_keys)
        self.assertEqual(len(pred.literals), 2)
        self.assertEqual(pred.literals[0].field, 'pt')
        self.assertEqual(pred.literals[1].field, 'pt')

    def test_remove_row_id_filter(self):
        fields = [
            DataField(0, '_ROW_ID', AtomicType('BIGINT')),
            DataField(1, 'f0', AtomicType('INT')),
        ]
        pb = PredicateBuilder(fields)
        and_pred = pb.and_predicates([pb.equal('_ROW_ID', 1), pb.greater_than('f0', 5)])
        result = remove_row_id_filter(and_pred)
        self.assertIsNotNone(result)
        self.assertEqual(result.field, 'f0')
        self.assertEqual(result.method, 'greaterThan')
        or_mixed = pb.or_predicates([
            pb.equal('_ROW_ID', 1),
            pb.greater_than('f0', 5),
        ])
        result = remove_row_id_filter(or_mixed)
        self.assertIsNotNone(result)
        self.assertEqual(result.method, 'or')
        self.assertEqual(len(result.literals), 2)
        self.assertEqual(result.literals[0].field, '_ROW_ID')
        self.assertEqual(result.literals[1].field, 'f0')
        or_row_id = pb.or_predicates([
            pb.equal('_ROW_ID', 1),
            pb.equal('_ROW_ID', 2),
        ])
        self.assertIsNone(remove_row_id_filter(or_row_id))
        or_no_row_id = pb.or_predicates([
            pb.greater_than('f0', 5),
            pb.less_than('f0', 10),
        ])
        result = remove_row_id_filter(or_no_row_id)
        self.assertIsNotNone(result)
        self.assertEqual(result.method, 'or')
        self.assertEqual(len(result.literals), 2)
