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


"""Daft must use the catalog table's own split and commit implementations."""

import pickle

import pyarrow as pa
import pytest

from pypaimon import Schema
from pypaimon.daft.daft_paimon import _read_table, _source_for_table, _write_table

daft = pytest.importorskip("daft")


@pytest.fixture
def rest():
    from pypaimon.tests.rest.rest_base_test import RESTBaseTest
    fixture = RESTBaseTest()
    fixture.setUp()
    try:
        yield fixture.rest_catalog, fixture.options
    finally:
        fixture.tearDown()


def test_format_table_commit_and_read(rest):
    catalog, options = rest
    name = "default.events_format"
    schema = Schema.from_pyarrow_schema(
        pa.schema([("id", pa.int32())]),
        options={"type": "format-table", "file.format": "parquet", "target-file-row-num": "1"})
    catalog.create_table(name, schema, False)
    table = catalog.get_table(name)
    summary = _write_table(daft.from_pydict({"id": [1, 2]}), table).to_pydict()
    assert summary["rows"] == [1, 1]
    assert all(size > 0 for size in summary["file_size"])
    assert len(set(summary["file_name"])) == 2
    assert sorted(_read_table(table, options).to_pydict()["id"]) == [1, 2]

    # NativeRunner can ignore into_partitions(). Supply independent input partitions.
    replacement = daft.from_arrow([pa.table({"id": [i]}) for i in range(3, 7)])
    summary = _write_table(replacement, table, mode="overwrite").to_pydict()
    assert sum(summary["rows"]) == 4
    assert set(summary["operation"]) == {"OVERWRITE"}
    assert sorted(_read_table(table, options).to_pydict()["id"]) == [3, 4, 5, 6]
    _write_table(replacement.where(daft.col("id") > 6), table, mode="overwrite").to_pydict()
    assert _read_table(table, options).to_pydict()["id"] == []


def test_overwrite_null_partition_and_filter(rest):
    catalog, options = rest
    schema = Schema.from_pyarrow_schema(
        pa.schema([("id", pa.int64()), ("pt", pa.string())]), partition_keys=["pt"],
        options={"type": "format-table", "file.format": "parquet"})
    catalog.create_table("default.partitioned", schema, False)
    table = catalog.get_table("default.partitioned")
    _write_table(daft.from_pydict({"id": [99, 98], "pt": ["old", None]}), table)
    replacement = daft.from_pydict({"id": [1, 2], "pt": ["A", None]})
    _write_table(replacement, table, mode="overwrite").to_pydict()
    assert sorted(_read_table(table, options).to_pydict()["id"]) == [1, 2, 99]
    df = _read_table(table, options)
    assert df.where(daft.col("pt").is_null()).select("id").to_pydict() == {"id": [2]}


@pytest.mark.python_only
def test_legacy_format_file_without_partition_directory(rest):
    # Older Python writers stopped constructing the path at the first null key.
    catalog, options = rest
    schema = Schema.from_pyarrow_schema(
        pa.schema([("id", pa.int64()), ("pt", pa.string())]), partition_keys=["pt"],
        options={"type": "format-table", "file.format": "parquet"})
    catalog.create_table("default.legacy", schema, False)
    table = catalog.get_table("default.legacy")
    _write_table(daft.from_pydict({"id": [1, 2], "pt": ["A", None]}), table)
    import pyarrow.parquet as pq
    with table.file_io.new_output_stream(table.location() + "/legacy.parquet") as out:
        pq.write_table(pa.table({"id": [3, 4], "pt": [None, "B"]}), out)
    df = _read_table(table, options)
    assert sorted(df.where(daft.col("pt").is_null()).select("id").to_pydict()["id"]) == [2, 3]
    assert df.where(daft.col("pt") == "B").select("id").to_pydict() == {"id": [4]}


def test_format_task_preserves_layout_and_discards_retried_append(rest):
    from daft.recordbatch.micropartition import MicroPartition
    from pypaimon.daft.daft_datasink import PaimonDataSink
    from pypaimon.table.source.split import is_native_split

    catalog, options = rest
    name = "default.layout"
    schema = Schema.from_pyarrow_schema(
        pa.schema([("id", pa.int64()), ("pt", pa.string())]), partition_keys=["pt"],
        options={"type": "format-table", "file.format": "parquet"})
    catalog.create_table(name, schema, False)
    table = catalog.get_table(name).copy({"format-table.partition-path-only-value": "true",
                                          "partition.default-name": "__NULL__"})
    for mode, value in (("append", 1), ("overwrite", 2)):
        sink = PaimonDataSink(table, mode)
        worker = pickle.loads(pickle.dumps(sink))
        block = MicroPartition.from_arrow(pa.table({"id": [value, value], "pt": ["A", None]}))
        if mode == "append":
            list(worker.write(iter([block])))  # The scheduler lost this attempt's result.
            assert not table.new_read_builder().new_scan().plan().splits()
        sink.finalize(list(worker.write(iter([block]))))
        splits = table.new_read_builder().new_scan().plan().splits()
        paths = [f.path for s in splits for f in s.files()] if is_native_split(splits[0]) else [
            s.file_path for s in splits]
        assert {path.split("/")[-2] for path in paths} == {"A", "__NULL__"}
        assert _read_table(table, options).to_pydict()["id"] == [value, value]


@pytest.mark.parametrize("precision,unit,ticks", [
    (3, "us", 3723123000),
    # Java and Rust store Parquet TIME as milliseconds. Python also preserves finer units.
    pytest.param(6, "us", 3723123456, marks=pytest.mark.python_only),
    pytest.param(9, "ns", 3723123456789, marks=pytest.mark.python_only),
])
def test_format_time_precision_roundtrip(rest, precision, unit, ticks):
    from pypaimon.schema.data_types import AtomicType, DataField

    catalog, options = rest
    name = "default.clocks"
    schema = Schema([DataField(0, "clock", AtomicType(f"TIME({precision})"))],
                    options={"type": "format-table", "file.format": "parquet"})
    catalog.create_table(name, schema, False)
    table = catalog.get_table(name)
    data = pa.table({"clock": pa.array([ticks], pa.time64(unit))})
    _write_table(daft.from_arrow(data), table).to_pydict()
    result = _read_table(table, options).to_arrow()
    assert result["clock"].cast(pa.time64(unit)).cast(pa.int64()).to_pylist() == [ticks]


def test_system_table_restores_full_identifier_and_reader(tmp_path):
    from pypaimon import CatalogFactory

    options = {"warehouse": str(tmp_path)}
    catalog = CatalogFactory.create(options)
    catalog.create_database("db", False)
    catalog.create_table("db.events", Schema.from_pyarrow_schema(
        pa.schema([("id", pa.int32())]), options={"read.parallelism": "2"}), False)
    table = catalog.get_table("db.events$options")
    source = pickle.loads(pickle.dumps(_source_for_table(table, options)))
    assert source._table.full_name() == table.full_name()
    data = source.read().select("key").to_pydict()
    assert "read.parallelism" in data["key"]

    base = catalog.get_table("db.events")
    empty = pickle.dumps(_source_for_table(base.copy_with_snapshot(None), options))
    _write_table(daft.from_pydict({"id": [1]}), base)
    delta = base.copy({"scan.mode": "latest-delta"}).pin_read_view()
    captured = pickle.dumps(_source_for_table(delta, options))
    _write_table(daft.from_pydict({"id": [2]}), base)
    assert pickle.loads(empty).read().to_pydict() == {"id": []}
    assert pickle.loads(captured).read().to_pydict() == {"id": [1]}
    files = catalog.get_table("db.events$files").copy({"scan.snapshot-id": "1"})
    historical = pickle.loads(pickle.dumps(_source_for_table(files, options)))
    assert historical.read().select("record_count").to_pydict() == {"record_count": [1]}


@pytest.mark.parametrize("descending", [True, False])
def test_historical_worker_retains_explicit_merge_order(tmp_path, descending):
    from pypaimon import CatalogFactory
    from pypaimon.daft import PaimonTable
    from pypaimon.schema.schema_change import SchemaChange

    options = {"warehouse": str(tmp_path)}
    catalog = CatalogFactory.create(options)
    catalog.create_database("db", False)
    key = "sequence.field.sort-order"
    settings = {"sequence.field": "seq", "bucket": "1", "write-only": "true"}
    if not descending:
        settings[key] = "descending"
    catalog.create_table("db.events", Schema.from_pyarrow_schema(
        pa.schema([("id", pa.int64()), ("seq", pa.int64())]), primary_keys=["id"], options=settings), False)
    table = catalog.get_table("db.events")
    for seq in [20, 10]:
        builder = table.new_batch_write_builder()
        writer = builder.new_write()
        writer.write_arrow(pa.table({"id": [1], "seq": [seq]}))
        builder.new_commit().commit(writer.prepare_commit())
        writer.close()
    change = SchemaChange.set_option(key, "descending") if descending else SchemaChange.remove_option(key)
    catalog.alter_table("db.events", [change])
    # Explicitly select the same order as the current schema, including
    # removal. Snapshot 2 was written under the opposite order.
    view = catalog.get_table("db.events").copy({"scan.snapshot-id": "2", key: "descending" if descending else None})
    for source in [view, view.pin_read_view()]:
        assert PaimonTable(source, options).read().to_pydict() == {"id": [1], "seq": [10 if descending else 20]}


def test_path_based_pinned_incremental_source_restores_branch(tmp_path):
    from pypaimon import CatalogFactory
    from pypaimon.table.table import Table

    catalog = CatalogFactory.create({"warehouse": str(tmp_path)})
    catalog.create_database("db", False)
    catalog.create_table("db.events", Schema.from_pyarrow_schema(pa.schema([("id", pa.int64())])), False)
    main = catalog.get_table("db.events")
    _write_table(daft.from_pydict({"id": [1]}), main)
    main.create_tag("base", 1)
    main.create_branch("dev", tag_name="base")
    _write_table(daft.from_pydict({"id": [2]}), main)
    _write_table(daft.from_pydict({"id": [3]}), catalog.get_table("db.events$branch_dev"))
    pinned = Table.from_path(main.location()).copy({"branch": "dev", "incremental-between": "1,2"}).pin_read_view()
    source = pickle.loads(pickle.dumps(_source_for_table(pinned, {})))
    assert source._table.current_branch() == "dev"
    assert source.read().to_pydict() == {"id": [3]}


def test_format_worker_restores_removed_option(rest):
    catalog, options = rest
    name = "default.text_delimiter"
    catalog.create_table(name, Schema.from_pyarrow_schema(
        pa.schema([("data", pa.string())]),
        options={"type": "format-table", "file.format": "text", "text.line-delimiter": "|"}), False)
    table = catalog.get_table(name).copy({"text.line-delimiter": None})
    _write_table(daft.from_pydict({"data": ["a", "b"]}), table)
    source = pickle.loads(pickle.dumps(_source_for_table(table, options)))
    assert "text.line-delimiter" not in source._table.options()
    assert source.read().to_pydict() == {"data": ["a", "b"]}


@pytest.mark.parametrize("dtype,value", [
    (pa.binary(), b"abc"),
    (pa.time64("us"), 123000),
    pytest.param(pa.time64("us"), 123456, marks=pytest.mark.python_only),
])
def test_format_partition_filter_uses_physical_values(rest, dtype, value):
    catalog, options = rest
    name = "default.typed_partition"
    catalog.create_table(name, Schema.from_pyarrow_schema(
        pa.schema([("id", pa.int64()), ("pt", dtype)]), partition_keys=["pt"],
        options={"type": "format-table", "file.format": "parquet"}), False)
    table = catalog.get_table(name)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.table({"id": [1, 2], "pt": pa.array([value, None], type=dtype)}))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    df = _read_table(table, options)
    assert df.where(daft.col("pt").is_null()).select("id").to_pydict() == {"id": [2]}
    if pa.types.is_binary(dtype):
        assert df.where(daft.col("pt") == value).select("id").to_pydict() == {"id": [1]}


def test_object_table_uses_own_reader(rest):
    catalog, options = rest
    catalog.create_table("default.objects", Schema(options={"type": "object-table"}), False)
    table = catalog.get_table("default.objects")
    table.file_io.check_or_mkdirs(table.location())
    with table.file_io.new_output_stream(table.location() + "/sample") as out:
        out.write(b"abc")
    data = _read_table(table, options).where(daft.col("name") == "sample")
    assert data.select("length").limit(1).to_pydict() == {"length": [3]}
    table.file_io.check_or_mkdirs(table.location() + "/images")
    with table.file_io.new_output_stream(table.location() + "/images/img.jpg") as out:
        out.write(b"image")
    df = _read_table(table, options)
    assert df.where(daft.col("path").endswith(".jpg")).select("name").to_pydict() == {"name": ["img.jpg"]}
    assert df.where(daft.col("path").startswith("images/")).select("name", "path").to_pydict() == {
        "name": ["img.jpg"], "path": ["images/img.jpg"]}
