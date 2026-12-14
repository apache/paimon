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

"""Public format writes preserve behavior while backend I/O stays in execution."""

import inspect
from pathlib import Path
import subprocess
import sys
from unittest.mock import patch

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.table.format import Format, FormatTable, FormatTableCommit, FormatTableWrite


def _table(tmp_path, options=None):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
    catalog.create_database('default', True)
    schema = Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int32()), ('pt', pa.string())]),
        partition_keys=['pt'], options=options or {})
    catalog.create_table('default.data', schema, False)
    table = catalog.get_table('default.data')
    return FormatTable(table.file_io, table.identifier, table.table_schema,
                       str(tmp_path / 'format'), Format.PARQUET)


def _rows(paths):
    return sorted(
        row['id']
        for path in paths
        for row in pq.ParquetFile(path).read().to_pylist())


@pytest.mark.parametrize('format_option', ['file.format', 'vector.file.format'])
def test_removed_lance_format_cannot_publish_data(tmp_path, format_option):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
    catalog.create_database('default', True)
    schema = pa.schema([('id', pa.int32()), ('embedding', pa.list_(pa.float32(), 2))])
    options = {
        'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
        format_option: 'lance',
    }
    table = None
    writer = None
    try:
        with pytest.raises(ValueError, match='[Uu]nsupported.*lance'):
            catalog.create_table('default.removed', Schema.from_pyarrow_schema(schema, options=options), False)
            table = catalog.get_table('default.removed')
            writer = table.new_batch_write_builder().new_write()
            writer.write_arrow(pa.Table.from_pylist([{'id': 1, 'embedding': [1.0, 2.0]}], schema=schema))
            writer.prepare_commit()
    finally:
        if writer is not None:
            writer.abort()
            writer.close()
    if table is not None:
        assert table.snapshot_manager().get_latest_snapshot() is None


def test_public_format_import_does_not_import_python_execution():
    code = """
import sys
from pypaimon.table.format import FormatTableWrite, FormatTableCommit
assert FormatTableWrite.__module__ == 'pypaimon.table.format.format_table_write'
assert FormatTableCommit.__module__ == 'pypaimon.table.format.format_table_commit'
for name in ('format_table_write', 'format_table_commit'):
    assert 'pypaimon.execution.python.write.' + name not in sys.modules
"""
    subprocess.run([sys.executable, '-c', code], check=True)


def test_format_write_public_types_and_partitioned_rolling(tmp_path):
    table = _table(tmp_path, {'target-file-row-num': '2'})
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    commit = builder.new_commit()
    assert type(writer) is FormatTableWrite
    assert type(commit) is FormatTableCommit
    assert writer.table is table
    assert commit.table is table

    writer.write_arrow(pa.table({'id': [1, 2, 3, 4, 5], 'pt': ['a', 'a', 'b', 'b', 'b']}))
    messages = writer.prepare_commit()
    paths = messages[0].written_paths
    assert sorted(pq.ParquetFile(path).metadata.num_rows for path in paths) == [1, 2, 2]
    assert _rows(paths) == [1, 2, 3, 4, 5]
    assert writer.prepare_commit() == messages
    commit.commit(messages)
    with pytest.raises(RuntimeError, match='only one commit'):
        commit.commit(messages)
    writer.close()
    commit.close()


def test_format_overwrite_and_explicit_abort_keep_other_files(tmp_path):
    table = _table(tmp_path)
    writer = table.new_batch_write_builder().new_write()
    writer.write_pandas(pd.DataFrame({'id': [1, 2], 'pt': ['a', 'b']}))
    old_paths = writer.prepare_commit()[0].written_paths
    writer.close()
    data_schema = pq.ParquetFile(old_paths[0]).schema_arrow
    partition_a = Path(old_paths[0]).parent
    marker = partition_a / '_retained_metadata'
    marker.write_text('keep')
    reserved_names = ('_temporary', '.staging', 'schema')
    reserved_files = []
    for name in reserved_names:
        path = partition_a / name / 'data.parquet'
        path.parent.mkdir()
        pq.write_table(pa.table({'id': [99], 'pt': ['a']}), str(path))
        reserved_files.append(path)
    original_list_status = table.file_io.list_status

    def list_status(path):
        if Path(path).name in reserved_names:
            raise PermissionError(f"Cannot list {path}")
        return original_list_status(path)

    builder = table.new_batch_write_builder().overwrite({'pt': 'a'})
    overwrite = builder.new_write()
    with patch.object(table.file_io, 'list_status', side_effect=list_status):
        overwrite.write_arrow_batch(pa.record_batch([[3], ['a']], schema=data_schema))
        overwrite.write_arrow_batch(pa.record_batch([[4], ['a']], schema=data_schema))
        messages = overwrite.prepare_commit()
        reader = table.new_read_builder()
        rows = reader.new_read().to_arrow(reader.new_scan().plan().splits()).to_pylist()
        assert sorted(row['id'] for row in rows) == [2, 3, 4]
    assert marker.read_text() == 'keep'
    assert not Path(old_paths[0]).exists()
    assert Path(old_paths[1]).exists()
    assert _rows(messages[0].written_paths) == [3, 4]
    overwrite.close()

    commit = builder.new_commit()
    commit.abort(messages)
    assert all(not Path(path).exists() for path in messages[0].written_paths)
    assert marker.read_text() == 'keep'
    assert Path(old_paths[1]).exists()
    assert _rows(reserved_files) == [99, 99, 99]
    commit.close()


@pytest.mark.parametrize('failure', ['delete_false', 'delete_error', 'list_error'])
def test_format_overwrite_cleanup_failure_requires_fresh_writer(tmp_path, failure):
    table = _table(tmp_path, {'target-file-row-num': '1'})
    writer = table.new_batch_write_builder().new_write()
    writer.write_arrow(pa.table({'id': [1, 2, 3, 4], 'pt': ['a', 'b', 'b', 'c']}))
    old_paths = writer.prepare_commit()[0].written_paths
    writer.close()
    directory = Path(table.location()) / 'pt=b'
    old_partition_files = {Path(path) for path in old_paths if Path(path).parent == directory}

    method = 'list_status' if failure == 'list_error' else 'delete'
    original = getattr(table.file_io, method)
    error = (OSError('listing failed') if failure == 'list_error'
             else PermissionError('deletion denied'))
    delete_count = 0
    failed_path = None

    def fail_cleanup(path, *args):
        nonlocal delete_count, failed_path
        should_fail = method == 'list_status' and str(path) == str(directory)
        if method == 'delete' and Path(path).parent == directory:
            delete_count += 1
            should_fail = delete_count == 2
        if should_fail:
            failed_path = str(path)
            if failure == 'delete_false':
                return False
            raise error
        return original(path, *args)

    builder = table.new_batch_write_builder().overwrite({})
    overwrite = builder.new_write()
    commit = builder.new_commit()
    data = pa.table({'id': [5, 6], 'pt': ['a', 'b']})
    try:
        with patch.object(table.file_io, method, side_effect=fail_cleanup):
            with pytest.raises(OSError) as exc:
                overwrite.write_arrow(data)
        assert failed_path in str(exc.value)
        if failure != 'delete_false':
            assert exc.value.__cause__ is error
        assert set(directory.glob('*.parquet')) <= old_partition_files
        messages = overwrite.prepare_commit()
        assert _rows(messages[0].written_paths) == [5]

        files_after_failure = set(Path(table.location()).rglob('*.parquet'))
        with pytest.raises(RuntimeError, match='Abort.*new writer'):
            overwrite.write_arrow(data)
        assert set(Path(table.location()).rglob('*.parquet')) == files_after_failure
        assert overwrite.prepare_commit() == messages

        commit.abort(messages)
        overwrite.close()
        overwrite = builder.new_write()
        overwrite.write_arrow(data)
        commit.commit(overwrite.prepare_commit())
        reader = table.new_read_builder()
        rows = reader.new_read().to_arrow(reader.new_scan().plan().splits()).to_pylist()
        assert sorted((row['pt'], row['id']) for row in rows) == [('a', 5), ('b', 6), ('c', 4)]
    finally:
        overwrite.close()
        commit.close()


@pytest.mark.parametrize('delete_result', ['false', 'not_found'])
def test_format_overwrite_succeeds_after_concurrent_delete(tmp_path, delete_result):
    table = _table(tmp_path)
    writer = table.new_batch_write_builder().new_write()
    writer.write_arrow(pa.table({'id': [1], 'pt': ['a']}))
    old_path = writer.prepare_commit()[0].written_paths[0]
    writer.close()
    directory = Path(old_path).parent
    original_delete = table.file_io.delete

    def delete_after_concurrent_removal(path, recursive=False):
        if path == old_path:
            # The helper has listed this real file, but another writer removes it first.
            Path(path).unlink()
            if delete_result == 'not_found':
                raise FileNotFoundError(path)
        return original_delete(path, recursive)

    builder = table.new_batch_write_builder().overwrite({'pt': 'a'})
    overwrite = builder.new_write()
    commit = builder.new_commit()
    try:
        with patch.object(table.file_io, 'delete', side_effect=delete_after_concurrent_removal) as delete:
            overwrite.write_arrow(pa.table({'id': [2], 'pt': ['a']}))
        delete.assert_called_once_with(old_path, False)
        messages = overwrite.prepare_commit()
        commit.commit(messages)
        assert set(directory.glob('*.parquet')) == {
            Path(path) for path in messages[0].written_paths}
        assert _rows(directory.glob('*.parquet')) == [2]
    finally:
        overwrite.close()
        commit.close()


@pytest.mark.parametrize('value', ['0', '-1', str(2 ** 63)])
def test_format_writer_retains_eager_row_limit_validation(tmp_path, value):
    table = _table(tmp_path)
    table.options()['target-file-row-num'] = value
    with pytest.raises(ValueError, match='target-file-row-num'):
        FormatTableWrite(table)
    assert not Path(table.location()).exists()


def test_format_writer_checks_parquet_options_at_construction(tmp_path):
    table = _table(tmp_path, {'parquet.write-page-index.enabled': 'true'})
    with patch.object(pa, '__version__', '12.0.1'):
        with pytest.raises(ValueError, match='PyArrow >= 13'):
            FormatTableWrite(table, overwrite=True)
    assert not Path(table.location()).exists()


def test_format_public_method_parameter_defaults_are_unchanged():
    parameters = inspect.signature(FormatTableWrite.__init__).parameters
    assert list(parameters) == ['self', 'table', 'overwrite', 'static_partitions']
    assert parameters['table'].default is inspect.Parameter.empty
    assert parameters['overwrite'].default is False
    assert parameters['static_partitions'].default is None
    assert list(inspect.signature(FormatTableCommit.commit).parameters) == ['self', 'commit_messages']
    assert list(inspect.signature(FormatTableCommit.abort).parameters) == ['self', 'commit_messages']


@pytest.mark.parametrize('input_method', ['write_arrow', 'write_pandas'])
@pytest.mark.parametrize('override', ['subclass', 'instance'])
def test_format_batch_write_public_overrides_are_honored(tmp_path, input_method, override):
    table = _table(tmp_path)
    batches = []

    class ObservedWriter(FormatTableWrite):
        def write_arrow_batch(self, data):
            batches.append(data)
            return super().write_arrow_batch(data)

    if override == 'subclass':
        writer = ObservedWriter(table)
    else:
        writer = FormatTableWrite(table)
        original = writer.write_arrow_batch

        def observed(data):
            batches.append(data)
            return original(data)

        writer.write_arrow_batch = observed
    data = pa.table({'id': [1, 2], 'pt': ['a', 'b']})
    value = data if input_method == 'write_arrow' else data.to_pandas()
    getattr(writer, input_method)(value)
    assert len(batches) == 1
    assert batches[0].to_pydict() == data.to_pydict()
    assert _rows(writer.prepare_commit()[0].written_paths) == [1, 2]
    writer.close()


@pytest.mark.parametrize('file_format, content', [
    (Format.PARQUET, b'not a data file'), (Format.ORC, b'not a data file'), (Format.CSV, b'a,b\n1,2,3\n')])
def test_format_read_raises_on_unreadable_file(tmp_path, file_format, content):
    table = _table(tmp_path)
    table._format = file_format
    directory = Path(table.location()) / 'pt=a'
    directory.mkdir(parents=True)
    (directory / ('bad.' + file_format.value)).write_bytes(content)
    reader = table.new_read_builder()
    with pytest.raises(RuntimeError, match='Failed to read .*bad'):
        reader.new_read().to_arrow(reader.new_scan().plan().splits())


@pytest.mark.parametrize('file_format, readable', [(Format.PARQUET, False), (Format.ORC, True), (Format.CSV, True)])
def test_format_reads_zero_byte_files_like_java(tmp_path, file_format, readable):
    table = _table(tmp_path)
    table._format = file_format
    directory = Path(table.location()) / 'pt=a'
    directory.mkdir(parents=True)
    (directory / ('empty.' + file_format.value)).write_bytes(b'')
    reader = table.new_read_builder()
    splits = reader.new_scan().plan().splits()
    if readable:
        assert reader.new_read().to_arrow(splits).num_rows == 0
    else:
        with pytest.raises(RuntimeError, match='Failed to read .*empty'):
            reader.new_read().to_arrow(splits)


def test_format_scan_raises_listing_errors(tmp_path):
    table = _table(tmp_path)
    with patch.object(type(table.file_io), 'list_status', side_effect=OSError('connection reset')):
        with pytest.raises(OSError, match='connection reset'):
            table.new_read_builder().new_scan().plan()


def test_format_scan_skips_directory_that_vanishes_after_listing(tmp_path):
    table = _table(tmp_path)
    for pt in ('a', 'b'):
        directory = Path(table.location()) / f'pt={pt}'
        directory.mkdir(parents=True)
        pq.write_table(pa.table({'id': [1]}), str(directory / 'data.parquet'))
    file_io_type = type(table.file_io)
    list_status = file_io_type.list_status

    def list_status_while_pt_b_vanishes(self, path):
        if path.rstrip('/').endswith('pt=b'):
            raise FileNotFoundError(path)
        return list_status(self, path)

    with patch.object(file_io_type, 'list_status', list_status_while_pt_b_vanishes):
        splits = table.new_read_builder().new_scan().plan().splits()
    assert [split.partition for split in splits] == [{'pt': 'a'}]
