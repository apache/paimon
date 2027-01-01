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
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon.tests.split_utils import python_split
from pypaimon.tests.commit_utils import message_files
from pypaimon.execution.native.rust_table import RustTable
from pypaimon.tests.table_utils import python_table
from pypaimon import CatalogFactory, Schema
from pypaimon.tests.commit_utils import is_native_commit
from pypaimon.schema.data_types import AtomicType, DataField
from pypaimon.table.row.blob import Blob, VideoFrameDescriptor
from pypaimon.table.row.generic_row import GenericRow

pytestmark = pytest.mark.execution_defaults


def _table(tmp_path, multiple, external=False, catalog=None, variant=False):
    if catalog is None:
        catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
    catalog.create_database('db', True)
    names = ['left', 'right'] if multiple else ['left']
    fields = [DataField(0, 'id', AtomicType('INT'))]
    fields.extend(DataField(index + 1, name, AtomicType('BLOB')) for index, name in enumerate(names))
    if variant:
        fields.append(DataField(len(fields), 'payload', AtomicType('VARIANT')))
    options = {'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
               'video-frame-field': ','.join(names)}
    if external:
        options['data-file.external-paths'] = (tmp_path / 'external').as_uri()
    catalog.create_table('db.t', Schema(fields=fields, options=options), False)
    table = catalog.get_table('db.t')
    sources = []
    for ordinal in range(4 if multiple else 2):
        source = tmp_path / ('source-%d.mp4' % ordinal)
        source.write_bytes(bytes([ordinal + 1]) * 10)
        sources.append(source.as_uri())
    builder = python_table(table).new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        for row, (ordinal, frame) in enumerate([(0, 2), (0, 3), (None, None), (1, 7), (1, 8), (0, 10)]):
            values = [row]
            for index in range(len(names)):
                if ordinal is None:
                    values.append(None)
                else:
                    uri = sources[ordinal + index * 2]
                    descriptor = VideoFrameDescriptor(uri, 0, 10, frame)
                    values.append(Blob.from_descriptor(table.file_io.uri_reader_factory.create(uri), descriptor))
            if variant:
                from pypaimon.data.generic_variant import GenericVariant
                values.append(GenericVariant.to_arrow_array([
                    GenericVariant.from_python({'score': 1.5})])[0].as_py())
            writer.write_row(GenericRow(values, table.fields))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    return table


def _read(table, projection=None, filtered=False, limit=None):
    builder = table.new_read_builder()
    if projection is not None:
        builder.with_projection(projection)
    if filtered:
        builder.with_filter(table.new_read_builder().new_predicate_builder().greater_than('id', 0))
    if limit is not None:
        builder.with_limit(limit)
    read = builder.new_read()
    splits = builder.new_scan().plan().splits()
    if isinstance(table, RustTable):
        with patch(
            'pypaimon.execution.python.read.table_read.PythonTableRead',
            side_effect=AssertionError('unexpected Python fallback')
        ):
            return read.to_arrow(splits), read.to_arrow_batch_reader(splits).read_all()
    return read.to_arrow(splits), read.to_arrow_batch_reader(splits).read_all()


@pytest.mark.parametrize('multiple', [False, True])
@pytest.mark.parametrize('external', [False, True])
@pytest.mark.parametrize('descriptor_mode', [False, True])
def test_video_reads_frame_descriptors(
        tmp_path, multiple, external, descriptor_mode):
    table = _table(tmp_path, multiple, external).copy({'blob-as-descriptor': str(descriptor_mode).lower()})
    expected = sorted(_read(python_table(table))[0].to_pylist(), key=lambda row: row['id'])
    for result in _read(table):
        rows = sorted(result.to_pylist(), key=lambda row: row['id'])
        assert rows == expected and len(rows) == 6
        for name in ('left', 'right') if multiple else ('left',):
            assert rows[2][name] is None
            frames = [VideoFrameDescriptor.deserialize(row[name]) for row in rows if row[name] is not None]
            assert [frame.frame_index for frame in frames] == [2, 3, 7, 8, 10]
            assert frames[0].payload_descriptor == frames[1].payload_descriptor == frames[4].payload_descriptor
            assert frames[2].payload_descriptor == frames[3].payload_descriptor


def test_iterator_keeps_frame_descriptors_in_payload_mode(tmp_path):
    table = _table(tmp_path, False)
    for source in (table, python_table(table)):
        builder = source.copy({'blob-as-descriptor': 'false'}).new_read_builder()
        builder.with_projection(['left', 'id', 'left'])
        rows = builder.new_read().to_iterator(builder.new_scan().plan())
        frames = {row.get_field(1): [row.get_blob(i).to_descriptor().frame_index for i in (0, 2)]
                  for row in rows if row.get_field(0) is not None}
        assert frames == {0: [2, 2], 1: [3, 3], 3: [7, 7], 4: [8, 8], 5: [10, 10]}


@pytest.mark.parametrize('projection', [[], ['id'], {'frame': 'left'}, ['left', 'left', 'id']])
@pytest.mark.parametrize('limit', [None, 3])
def test_video_projection_filter_and_limit_preserve_logical_rows(tmp_path, projection, limit):
    table = _table(tmp_path, True)
    expected = _read(python_table(table), projection, True, limit)[0]
    for result in _read(table, projection, True, limit):
        assert result.schema == expected.schema
        assert result.to_pylist() == expected.to_pylist()
        assert result.num_rows == expected.num_rows


def test_update_of_normal_columns_keeps_packed_video_frames(tmp_path, rest_client):
    table = _table(tmp_path, False, catalog=rest_client).copy(
        {})
    before = _read(table)[0].to_pylist()
    builder = table.new_batch_write_builder()
    update = builder.new_update().with_update_type(['id'])
    with patch('pypaimon.execution.python.write.table_update.PythonTableUpdate.update_by_arrow_batches_with_row_id',
               side_effect=AssertionError('Python update fallback')):
        messages = update.update_by_arrow_batches_with_row_id(iter([
            pa.table({'_ROW_ID': [0], 'id': [20]}, schema=pa.schema([('_ROW_ID', pa.int64()), ('id', pa.int32())]))]))
    commit = builder.new_commit()
    try:
        assert any(file.first_row_id is not None for message in messages for file in message_files(message))
        with patch('pypaimon.execution.python.write.table_commit.create_python_commit',
                   side_effect=AssertionError('unexpected Python publication')):
            commit.commit(messages)
        assert is_native_commit(commit._execution)
    finally:
        commit.close()
    after = _read(table)[0].to_pylist()
    assert sorted(row['id'] for row in after) == [1, 2, 3, 4, 5, 20]
    assert [row['left'] for row in after] == [row['left'] for row in before]


def test_video_placeholder_preserves_older_frames_but_null_stops_them(tmp_path):
    from dataclasses import replace
    from pypaimon.execution.python.write.video_format_writer import VideoFormatWriter
    from pypaimon.table.source.split import DataSplit

    table = _table(tmp_path, False)
    builder = table.new_read_builder()
    split = builder.new_scan().plan().splits()[0]
    read = builder.new_read()
    before = read.to_arrow([split]).to_pylist()
    split = python_split(split)
    original = next(file for file in split.files if file.file_name.endswith('.video'))
    newer = tmp_path / 'newest.video'
    with newer.open('wb') as output:
        writer = VideoFormatWriter(output)
        try:
            for value in (Blob.PLACE_HOLDER, None, Blob.PLACE_HOLDER,
                          Blob.PLACE_HOLDER, Blob.PLACE_HOLDER, Blob.PLACE_HOLDER):
                writer.add_element(GenericRow([value], [DataField(0, 'left', AtomicType('BLOB'))]))
        finally:
            writer.close()
    added = replace(original, file_name=newer.name, file_path=str(newer), external_path=str(newer),
                    file_size=newer.stat().st_size, min_sequence_number=original.max_sequence_number + 1,
                    max_sequence_number=original.max_sequence_number + 1)
    combined = DataSplit(split.files + [added], split.partition, split.bucket,
                         snapshot_id=split.snapshot_id, bucket_path=split.bucket_path,
                         total_buckets=split.total_buckets)
    expected = [dict(row) for row in before]
    expected[1]['left'] = None
    with patch(
        'pypaimon.execution.python.read.table_read.PythonTableRead',
        side_effect=AssertionError('unexpected Python fallback')
    ):
        for result in (read.to_arrow([combined]), read.to_arrow_batch_reader([combined]).read_all()):
            assert result.to_pylist() == expected


def test_video_deletion_vectors_filter_both_arrow_readers(tmp_path, rest_client):
    from pypaimon.execution.python.write.table_delete import PythonTableDeleteByRowId

    table = _table(tmp_path, True, catalog=rest_client).copy(
        {'deletion-vectors.enabled': 'true'})
    builder = table.new_batch_write_builder()
    with patch.object(PythonTableDeleteByRowId, 'delete',
                      side_effect=AssertionError('Python delete fallback')):
        messages = builder.new_update().delete_by_row_id([0, 2])
    commit = builder.new_commit()
    try:
        commit.commit(messages)
        assert commit._execution is not None
    finally:
        commit.close()
    for result in _read(table):
        rows = sorted(result.to_pylist(), key=lambda row: row['id'])
        assert [row['id'] for row in rows] == [1, 3, 4, 5]
        assert all(VideoFrameDescriptor.deserialize(row[name]).frame_index in (3, 7, 8, 10)
                   for row in rows for name in ('left', 'right'))


def test_variant_projection_with_full_video_split_stays_native(tmp_path):
    table = _table(tmp_path, False, variant=True)
    splits = table.new_read_builder().new_scan().plan().splits()
    assert any(file.file_name.endswith('.video') for split in splits for file in split.data_files())
    builder = table.new_read_builder().with_projection({
        'score': "try_variant_get(payload, '$.score', 'float')"})
    read = builder.new_read()
    with patch('pypaimon.execution.python.read.table_read.PythonTableRead',
               side_effect=AssertionError('unexpected Python fallback')):
        for result in (read.to_arrow(splits), read.to_arrow_batch_reader(splits).read_all()):
            assert result.to_pydict() == {'score': [1.5] * 6}
