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

"""Ray coordination uses public hooks without selecting either file backend."""

from decimal import Decimal
from pathlib import Path
import pickle
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest

from pypaimon import Schema
from pypaimon.ray.datasink import PaimonDatasink, PaimonWriteResult
from pypaimon.table.source import ReadBuilder


def test_ray_datasink_configuration_and_pickle_do_not_load_execution():
    source = r'''
import importlib.abc
import pickle
import sys
from types import SimpleNamespace

class BlockExecution(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.startswith(('pypaimon.execution.python', 'pypaimon.execution.native',
                                'pypaimon.execution.datasink', 'pypaimon_rust')):
            raise AssertionError('Ray configuration loaded execution: ' + fullname)

sys.meta_path.insert(0, BlockExecution())
from pypaimon.ray.datasink import PaimonDatasink, PaimonWriteResult

class Identifier:
    def get_full_name(self):
        return 'default.data'

table = SimpleNamespace(identifier=Identifier())
sink = PaimonDatasink(table, static_partition={'p': 'value'})
assert sink._is_overwrite()
restored = pickle.loads(pickle.dumps(sink))
assert type(restored) is PaimonDatasink
assert PaimonDatasink.__module__ == 'pypaimon.ray.datasink'
assert restored.__getstate__().keys() == sink.__getstate__().keys()
assert restored.static_partition == {'p': 'value'}
result = PaimonWriteResult(7, 11)
assert pickle.loads(pickle.dumps(result)) == result
assert type(result).__module__ == 'pypaimon.ray.datasink'
'''
    result = subprocess.run(
        [sys.executable, '-c', source],
        cwd=str(Path(__file__).resolve().parents[3]),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        universal_newlines=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr


def test_format_table_write_without_snapshot_callback(tmp_path):
    from pypaimon import CatalogFactory
    from pypaimon.table.format import Format
    from pypaimon.execution.python.table.format.format_table import FormatTable
    from pypaimon.ray.write import write_paimon_dataset

    catalog = CatalogFactory.create({"warehouse": str(tmp_path / "warehouse")})
    catalog.create_database("db", False)
    catalog.create_table("db.t", Schema.from_pyarrow_schema(pa.schema([("id", pa.int64())])), False)
    base = catalog.get_table("db.t")
    table = FormatTable(base.file_io, base.identifier, base.schema(), str(tmp_path / "format"),
                        format=Format.PARQUET)
    dataset = Mock()

    def run(sink, **kwargs):
        sink.on_write_start()
        sink.on_write_complete([sink.write([pa.table({"id": [value]})], None) for value in (1, 2)])

    dataset.write_datasink.side_effect = run
    assert write_paimon_dataset(dataset, table, overwrite=True) is None
    dataset.repartition.assert_not_called()
    reader = table.new_read_builder()
    rows = reader.new_read().to_arrow(reader.new_scan().plan().splits())
    assert sorted(rows["id"].to_pylist()) == [1, 2]
    PaimonDatasink(table, overwrite=True).on_write_complete([])
    assert not reader.new_scan().plan().splits()


def test_format_ray_attempts_publish_only_selected_files(tmp_path):
    from pypaimon.tests.format_write_execution_test import _table

    table = _table(tmp_path, schema=Schema.from_pyarrow_schema(pa.schema([("id", pa.int32())])))
    sink = PaimonDatasink(table)
    data = pa.table({"id": [1]})
    lost = sink.write([data], None)
    retry = sink.write([data], None)
    reader = table.new_read_builder()
    assert not reader.new_scan().plan().splits()
    sink.on_write_complete([retry])
    table.new_batch_write_builder().new_commit().abort(lost)
    next_sink = PaimonDatasink(table)
    next_sink.on_write_complete([next_sink.write([pa.table({"id": pa.array([2], pa.int32())})], None)])
    rows = reader.new_read().to_arrow(reader.new_scan().plan().splits())
    assert rows.schema.field("id").type == pa.int32()
    assert sorted(rows["id"].to_pylist()) == [1, 2]


def test_file_store_ray_overwrite_does_not_request_schema_for_format_checks(tmp_path):
    from pypaimon import CatalogFactory
    from pypaimon.ray.write import write_paimon_dataset

    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    catalog.create_table('default.t', Schema.from_pyarrow_schema(pa.schema([('id', pa.int64())])), False)
    table = catalog.get_table('default.t')
    dataset = Mock()
    write_paimon_dataset(dataset, table, overwrite=True)
    dataset.schema.assert_not_called()
    dataset.write_datasink.assert_called_once()


@pytest.mark.execution_defaults
@pytest.mark.parametrize("native", [False, True])
def test_format_ray_empty_overwrite_validates_available_columns(tmp_path, native):
    from pypaimon.table.table_factory import is_rust_table
    from pypaimon.ray.write import write_paimon_dataset

    schema = pa.schema([("id", pa.int32())])
    if native:
        pytest.importorskip("pypaimon_rust")
        from pypaimon.tests.catalog.file_table_test import _format_table
        table = _format_table(tmp_path, schema)
    else:
        from pypaimon.tests.format_write_execution_test import _table
        table = _table(tmp_path, schema=Schema.from_pyarrow_schema(schema))
    assert is_rust_table(table) == native
    sink = PaimonDatasink(table)
    sink.on_write_start(schema)
    sink.on_write_complete([sink.write([pa.table({"id": [1]}, schema=schema)], None)])
    dataset = Mock()
    dataset.write_datasink.side_effect = lambda sink, **kwargs: sink.on_write_complete([])
    invalid = pa.table({"typo": pa.array([], pa.int32())})
    dataset.schema.return_value = invalid.schema
    with patch.object(table, 'new_batch_write_builder', side_effect=AssertionError('created a builder')):
        with pytest.raises(ValueError, match="typo"):
            write_paimon_dataset(dataset, table, overwrite=True)
        with pytest.raises(ValueError, match="typo"):
            PaimonDatasink(table, overwrite=True).on_write_start(invalid.schema)
    dataset.schema.assert_called_once_with(fetch_if_missing=False)
    dataset.write_datasink.assert_not_called()
    with pytest.raises(ValueError, match="typo"):
        PaimonDatasink(table, overwrite=True).write([invalid], None)
    reader = table.new_read_builder()
    assert reader.new_read().to_arrow(reader.new_scan().plan().splits()).to_pydict() == {"id": [1]}
    dataset.schema.return_value = schema
    write_paimon_dataset(dataset, table, overwrite=True)
    assert not reader.new_scan().plan().splits()


def test_format_ray_append_after_inferred_local_write(tmp_path):
    from pypaimon.tests.format_write_execution_test import _table

    table = _table(tmp_path)
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    writer.write_arrow(pa.table({"id": [1], "pt": ["A"]}))
    builder.new_commit().commit(writer.prepare_commit())
    writer.close()
    sink = PaimonDatasink(table)
    sink.on_write_complete([sink.write([pa.table({"id": [2], "pt": ["A"]})], None)])
    reader = table.new_read_builder()
    rows = reader.new_read().to_arrow(reader.new_scan().plan().splits())
    assert rows.schema.field("id").type == pa.int32()
    assert sorted(rows["id"].to_pylist()) == [1, 2]


@pytest.mark.parametrize("static", [True, False])
def test_format_ray_overwrites_equivalent_decimal_directories(tmp_path, static):
    from pypaimon.tests.format_write_execution_test import _table

    table = _table(tmp_path, pa_schema=pa.schema([("id", pa.int64()), ("pt", pa.decimal128(9, 2))]))
    writer = table.new_batch_write_builder().new_write()
    writer.write_arrow(pa.table({"id": [1, 3], "pt": [Decimal("1"), Decimal("2")]}))
    writer.close()
    partition = {"pt": Decimal("1")}
    sink = PaimonDatasink(table, overwrite=True, static_partition=partition if static else None)
    sink.on_write_complete([sink.write([pa.table({"id": [2], "pt": [Decimal("1")]})], None)])
    reader = table.new_read_builder()
    assert sorted(reader.new_read().to_arrow(reader.new_scan().plan().splits())["id"].to_pylist()) == [2, 3]
    PaimonDatasink(table, static_partition=partition).on_write_complete([])
    assert reader.new_read().to_arrow(reader.new_scan().plan().splits())["id"].to_pylist() == [3]


@pytest.mark.skipif(sys.platform == "win32", reason="Windows disallows colons in directory names")
def test_format_ray_overwrites_duplicate_timestamp_partitions(tmp_path):
    from pypaimon.tests.format_write_execution_test import _table

    dtype = pa.timestamp("ms", tz="Asia/Shanghai")
    table = _table(tmp_path, pa_schema=pa.schema([("id", pa.int32()), ("pt", dtype)]))
    partition = pa.array([1700000000000], type=dtype)
    writer = table.new_batch_write_builder().new_write()
    writer.write_arrow(pa.table({"id": [1], "pt": partition}))
    writer.close()
    sink = PaimonDatasink(table, overwrite=True)
    sink.on_write_complete([sink.write([pa.table({"id": [2], "pt": partition})], None)])
    reader = table.new_read_builder()
    assert reader.new_read().to_arrow(reader.new_scan().plan().splits())["id"].to_pylist() == [2]
    table.new_batch_write_builder().overwrite({"pt": "2023-11-14T22:13:20Z"}).new_commit().commit([])
    assert not reader.new_scan().plan().splits()


def test_format_ray_overwrite_rejects_incompatible_input_before_publish(tmp_path):
    from pypaimon.tests.format_write_execution_test import _table

    schema = pa.schema([pa.field("id", pa.int32(), nullable=False), ("value", pa.string())])
    table = _table(tmp_path, schema=Schema.from_pyarrow_schema(schema))
    sink = PaimonDatasink(table, overwrite=True)
    valid = pa.table({"value": ["old"], "id": [1]})
    sink.on_write_complete([sink.write([valid], None)])
    for invalid in (pa.table({"typo": [2], "value": ["a"]}),
                    pa.table({"id": [2], "value": ["a"], "extra": [3]}),
                    pa.table({"id": [None], "value": ["a"]}),
                    pa.table({"id": [2 ** 40], "value": ["a"]}),
                    pa.Table.from_arrays([[1], [2]], names=["id", "id"])):
        with pytest.raises(ValueError):
            PaimonDatasink(table, overwrite=True).write([valid, invalid], None)
    reader = table.new_read_builder()
    rows = reader.new_read().to_arrow(reader.new_scan().plan().splits())
    assert rows.column_names == ["id", "value"]
    assert rows.to_pydict() == {"id": [1], "value": ["old"]}
    assert not list((tmp_path / "format").glob(".data-*"))


def test_ray_worker_write_retains_public_hook_and_serializable_row_count():
    class HookedSink(PaimonDatasink):
        def _is_overwrite(self):
            self.overwrite_checks += 1
            return True

    table = Mock(_read=ReadBuilder)
    table.identifier.get_full_name.return_value = 'default.data'
    schema = pa.schema([('id', pa.int64())])
    table.fields = Schema.from_pyarrow_schema(schema).fields
    table._read.schema_for_fields.return_value = schema
    builder = table.new_batch_write_builder.return_value
    builder.overwrite.return_value = builder
    writer = builder.new_write.return_value
    writer.prepare_commit.return_value = []
    sink = HookedSink(table, static_partition={'p': 'value'})
    sink.overwrite_checks = 0
    messages = sink.write([pa.table({'id': [1, 2, 3]})], None)

    assert sink.overwrite_checks == 1
    builder.overwrite.assert_called_once_with({'p': 'value'})
    writer.write_arrow.assert_called_once()
    assert writer.write_arrow.call_args[0][0].to_pydict() == {'id': [1, 2, 3]}
    writer.prepare_commit.assert_called_once_with()
    writer.close.assert_called_once_with()
    writer.abort.assert_not_called()
    restored = pickle.loads(pickle.dumps(messages))
    assert restored == []
    assert restored.row_count == 3
    assert sink._writer_builder is None


def test_ray_filters_each_file_store_message_once(tmp_path, monkeypatch):
    from pypaimon import CatalogFactory

    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    catalog.create_table('default.t', Schema.from_pyarrow_schema(pa.schema([('id', pa.int64())])), False)
    table = catalog.get_table('default.t')
    sink = PaimonDatasink(table)
    messages = sink.write([pa.table({'id': [1]})], None)
    message, = messages
    if hasattr(type(message), 'non_empty'):
        bulk = Mock(wraps=type(message).non_empty)
        monkeypatch.setattr(type(message), 'non_empty', staticmethod(bulk))
        monkeypatch.setattr(type(message), 'is_empty', Mock(side_effect=AssertionError('per-message filter')))
        sink.on_write_complete([messages])
        bulk.assert_called_once_with([message])
    else:
        with patch.object(type(message), 'is_empty', wraps=message.is_empty) as is_empty:
            sink.on_write_complete([messages])
        is_empty.assert_called_once_with()
    assert sink.commit_result.row_count == 1


def test_ray_skips_empty_increments_even_when_table_allows_empty_snapshots(tmp_path):
    from pypaimon import CatalogFactory
    from pypaimon.execution.common.commit_message import CommitMessage

    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    schema = Schema.from_pyarrow_schema(pa.schema([('id', pa.int64())]),
                                        options={'snapshot.ignore-empty-commit': 'false'})
    catalog.create_table('default.t', schema, False)
    sink = PaimonDatasink(catalog.get_table('default.t'))
    sink.on_write_complete([[CommitMessage(partition=(), bucket=0, new_files=[])]])
    assert sink._writer_builder is None
    assert sink.commit_result is None


def test_ray_commit_retains_public_hooks_and_reports_committed_snapshot():
    class HookedSink(PaimonDatasink):
        def on_write_start(self, schema=None):
            self.starts += 1
            return super().on_write_start(schema)

        @staticmethod
        def _extract_row_count(write_result, write_returns):
            return 23

    table = Mock()
    table.identifier.get_full_name.return_value = 'default.data'
    builder = table.new_batch_write_builder.return_value
    commit = builder.new_commit.return_value
    callbacks = []
    commit.add_commit_callback.side_effect = callbacks.append

    def publish(messages):
        for callback in callbacks:
            callback.call(SimpleNamespace(snapshot_id=7))

    commit.commit.side_effect = publish
    message = Mock()
    message.is_empty.return_value = False
    sink = HookedSink(table)
    sink.starts = 0
    sink.on_write_complete([[message]])

    assert sink.starts == 1
    assert sink.commit_result == PaimonWriteResult(23, 7)
    commit.commit.assert_called_once_with([message])
    commit.close.assert_called_once_with()
    table.snapshot_manager.assert_not_called()


def test_ray_coordination_can_run_without_importing_either_backend():
    source = r'''
import importlib.abc
import sys
from types import SimpleNamespace
from unittest.mock import Mock

class BlockBackends(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.startswith(('pypaimon.execution.python', 'pypaimon.execution.native', 'pypaimon_rust')):
            raise AssertionError('Ray coordination selected a backend directly: ' + fullname)

sys.meta_path.insert(0, BlockBackends())
import pyarrow as pa
from pypaimon import Schema
from pypaimon.ray.datasink import PaimonDatasink, PaimonWriteResult
from pypaimon.table.source import ReadBuilder

table = Mock(_read=ReadBuilder)
table.identifier.get_full_name.return_value = 'default.data'
schema = pa.schema([('id', pa.int64())])
table.fields = Schema.from_pyarrow_schema(schema).fields
table._read.schema_for_fields.return_value = schema
builder = table.new_batch_write_builder.return_value
writer = builder.new_write.return_value
message = Mock()
message.is_empty.return_value = False
writer.prepare_commit.return_value = [message]
commit = builder.new_commit.return_value
callbacks = []
commit.add_commit_callback.side_effect = callbacks.append
def publish(messages):
    for callback in callbacks:
        callback.call(SimpleNamespace(snapshot_id=19))
commit.commit.side_effect = publish

sink = PaimonDatasink(table)
messages = sink.write([pa.table({'id': [1, 2]})], None)
assert messages == [message]
sink.on_write_complete([messages])
assert sink.commit_result == PaimonWriteResult(2, 19)
sink.on_write_failed(RuntimeError('late scheduler failure'))
assert commit.commit.call_count == 1
writer.abort.assert_not_called()
assert not any(name.startswith(('pypaimon.execution.python', 'pypaimon.execution.native', 'pypaimon_rust'))
               for name in sys.modules)
'''
    result = subprocess.run(
        [sys.executable, '-c', source],
        cwd=str(Path(__file__).resolve().parents[3]),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        universal_newlines=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
