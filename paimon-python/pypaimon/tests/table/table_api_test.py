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

"""Exercise the public table contract without constructing a file-store table."""

import pickle
from unittest.mock import Mock, patch

import pyarrow as pa
import pyarrow.fs as pafs
import pytest

from pypaimon.table.source.plan import plan_snapshot_id
from pypaimon.execution.python.common import table_options as py_options
from pypaimon.common.identifier import Identifier
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.execution.python.filesystem.local_file_io import LocalFileIO
from pypaimon import CatalogFactory, Schema, Table
from pypaimon.table.table_factory import is_rust_table
from pypaimon.ray.split_provider import CatalogSplitProvider
from pypaimon.schema.table_schema import TableSchema
from pypaimon.tests.table_utils import python_schema
from pypaimon.table.format import Format
from pypaimon.execution.python.table.format.format_table import FormatTable
from pypaimon.execution.python.table.iceberg.iceberg_table import IcebergTable
from pypaimon.execution.python.table.object.object_table import ObjectTable
from pypaimon.table.sink import BatchTableCommit, BatchTableWrite, BatchWriteBuilder
from pypaimon.table.source import ReadBuilder, TableRead, TableScan


@pytest.fixture
def catalog(tmp_path):
    catalog = CatalogFactory.create({"warehouse": str(tmp_path / "warehouse")})
    catalog.create_database("db", False)
    schema = Schema.from_pyarrow_schema(
        pa.schema([("id", pa.int32()), ("label", pa.string())]),
        comment="events", options={"file.format": "parquet"})
    catalog.create_table("db.events", schema, False)
    return catalog


def _write(table: Table):
    builder = table.new_batch_write_builder()
    assert isinstance(builder, BatchWriteBuilder)
    writer = builder.new_write()
    commit = builder.new_commit()
    try:
        assert isinstance(writer, BatchTableWrite)
        assert isinstance(commit, BatchTableCommit)
        writer.write_arrow(pa.table({"id": pa.array([7], pa.int32()), "label": ["a"]}))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()


def _read(table: Table, projection):
    builder = table.new_read_builder().with_projection(projection).with_limit(1)
    assert isinstance(builder, ReadBuilder)
    assert [field.name for field in builder.read_type()] == projection
    scan = builder.new_scan()
    reader = builder.new_read()
    assert isinstance(scan, TableScan)
    assert isinstance(reader, TableRead)
    return reader.to_arrow(scan.plan().splits()).to_pydict()


@pytest.mark.parametrize("kind", ["paimon", "format", "object", "iceberg"])
def test_table_metadata_and_copy(catalog, tmp_path, kind):
    table: Table = catalog.get_table("db.events")
    if kind != "paimon":
        schema = TableSchema() if kind == "object" else python_schema(table)
        cls = {"format": FormatTable, "object": ObjectTable, "iceberg": IcebergTable}[kind]
        extra = {"format": Format.PARQUET} if kind == "format" else {}
        table = cls(table.file_io, table.identifier, schema, str(tmp_path / kind),
                    comment="events", uuid="catalog-uuid", **extra)
    assert isinstance(table, Table)
    assert table.name() == "events"
    assert table.full_name() == "db.events"
    if kind == "paimon":
        assert table.uuid() == f"db.events.{table.schema_manager.earliest_creation_time()}"
    else:
        assert table.uuid() == "catalog-uuid"
    assert table.comment() == "events"
    assert table.row_type().fields == table.fields
    assert table.field_names == [f.name for f in table.fields]
    assert table.primary_keys == table.partition_keys == []
    copied = table.copy({"read.parallelism": "3"})
    assert type(copied) is type(table)
    assert copied.uuid() == table.uuid()
    assert copied.location() == table.location()
    assert copied.file_io is table.file_io
    assert copied.options()["read.parallelism"] == "3"
    assert copied.options.get(py_options.READ_PARALLELISM) == 3
    assert "read.parallelism" not in table.options()
    assert "read.parallelism" not in copied.copy({"read.parallelism": None}).options()
    if kind == "iceberg":
        with pytest.raises(NotImplementedError):
            copied.new_read_builder()
    elif kind == "object":
        directory = tmp_path / kind
        directory.mkdir()
        (directory / "sample").touch()
        assert _read(copied, ["name", "length"]) == {"name": ["sample"], "length": [0]}
    else:
        _write(copied)
        assert _read(copied, ["label", "id"]) == {"label": ["a"], "id": [7]}
    if kind == "format":
        with pytest.raises(NotImplementedError, match="updates"):
            copied.new_batch_write_builder().new_update()
    if kind in ("object", "iceberg"):
        with pytest.raises(NotImplementedError):
            copied.new_batch_write_builder()
    if kind != "paimon":
        with pytest.raises(NotImplementedError):
            copied.latest_snapshot()


@pytest.mark.parametrize("primary_keys, options", [
    (["id"], {"bucket": "1"}),
    ([], {"row-tracking.enabled": "true", "data-evolution.enabled": "true"}),
])
def test_key_metadata_and_options(catalog, primary_keys, options):
    schema = Schema.from_pyarrow_schema(
        pa.schema([pa.field("id", pa.int32(), nullable=False), ("label", pa.string())]),
        primary_keys=primary_keys, options=options)
    catalog.create_table("db.keyed", schema, False)
    table: Table = catalog.get_table("db.keyed")
    assert table.primary_keys == primary_keys
    assert table.is_primary_key_table == bool(primary_keys)
    assert table.options.get(CoreOptions.DATA_EVOLUTION_ENABLED) == ("data-evolution.enabled" in options)
    table.options()["bucket"] = "5"
    assert table.options().get("bucket") != "5"
    _write(table)
    assert _read(table, ["id"]) == {"id": [7]}


def test_from_path_uses_catalog_identity(catalog, tmp_path):
    from pathlib import Path
    from shutil import copytree

    events = catalog.get_table("db.events")
    catalog.create_table("db.other", Schema.from_pyarrow_schema(pa.schema([("id", pa.int32())])), False)
    restored = Table.from_path(events.location() + "/")
    other = Table.from_path(catalog.get_table("db.other").location())
    assert restored.full_name() == "db.events"
    assert other.full_name() == "db.other"
    mtime = (Path(events.location()) / "schema/schema-0").stat().st_mtime_ns // 1_000_000
    assert restored.uuid() == events.uuid() == f"db.events.{mtime}"
    assert other.uuid() != restored.uuid()
    standalone = copytree(events.location(), tmp_path / "standalone")
    assert Table.from_path(str(standalone)).full_name() == "standalone"
    _write(events)
    literal = copytree(events.location(), tmp_path / "events$branch_archive")
    restored = Table.from_path(str(literal))
    assert restored.identifier.get_table_name() == literal.name
    assert restored.current_branch() == "main"
    assert _read(restored, ["id"]) == {"id": [7]}
    assert _read(pickle.loads(pickle.dumps(restored)), ["id"]) == {"id": [7]}


@pytest.mark.parametrize("options", [
    {"scan.mode": "from-timestamp"},
    {"scan.mode": "compacted-full"},
    {"scan.snapshot-id": "1", "incremental-between": "0,1"},
    {"scan.snapshot-id": "1", "scan.watermark": "123"},
    {"scan.snapshot-id": "1", "scan.tag-name": "foo"},
    {"scan.tag-name": "foo", "scan.version": "1"},
])
def test_pin_validates_before_replacing_selectors(catalog, options):
    table = catalog.get_table("db.events")
    _write(table)
    view = table.copy(options)
    error = (ValueError, NotImplementedError) if options.get("scan.mode") == "compacted-full" else ValueError
    with pytest.raises(error):
        view.new_read_builder().new_scan().plan()
    with pytest.raises(error):
        view.pin_read_view()
    with pytest.raises(error):
        view.copy_with_snapshot(table.latest_snapshot())


@pytest.mark.parametrize("version,key", [("1", "scan.snapshot-id"), ("2", "scan.tag-name")])
def test_pin_resolves_scan_version_before_checking_selectors(catalog, version, key):
    table = catalog.get_table("db.events")
    _write(table)
    _write(table)
    # A numeric tag takes precedence over the snapshot with the same name.
    table.create_tag("2", 1)
    view = table.copy({"scan.version": version, key: "overridden"})
    assert view.pin_read_view().resolve_snapshot().id == 1
    assert view.copy_with_snapshot(table.latest_snapshot()).resolve_snapshot().id == 2
    assert view.options()[key] == "overridden"
    assert view.options()["scan.version"] == version


def test_pin_uses_the_same_timestamp_view_as_the_scan(catalog):
    import time

    table = catalog.get_table("db.events")
    _write(table)
    view = table.copy({"scan.timestamp-millis": str(int(time.time() * 1000) + 60000)})
    _write(table)
    assert table.resolve_snapshot().id == 2
    selected = plan_snapshot_id(view.new_read_builder().new_scan().plan())
    assert view.resolve_snapshot().id == selected
    assert plan_snapshot_id(view.pin_read_view().new_read_builder().new_scan().plan()) == selected
    if is_rust_table(view):
        assert selected == 1


def test_restored_incremental_tag_scan_respects_captured_snapshot(catalog):
    table = catalog.get_table("db.events")
    _write(table)
    table.create_tag("start", 1)
    _write(table)
    head = table.latest_snapshot()
    _write(table)
    table.create_tag("end", 3)
    selected = table.copy({
        "incremental-between": "start,end",
        "incremental-between-tag-to-snapshot": "true",
    })
    pinned = selected.copy_with_snapshot(head)
    restored = pickle.loads(pickle.dumps(pinned))
    for source, count in [(selected, 2), (pinned, 1), (restored, 1)]:
        builder = source.new_read_builder()
        plan = builder.new_scan().plan()
        assert builder.new_read().to_arrow(plan.splits()).num_rows == count


def test_schema_refresh_preserves_empty_and_incremental_views(catalog):
    from pypaimon.schema.data_types import AtomicType
    from pypaimon.schema.schema_change import SchemaChange

    table = catalog.get_table("db.events")
    empty = table.pin_read_view()
    _write(table)
    delta = table.copy({"scan.mode": "latest-delta"}).pin_read_view()
    incremental = table.copy({"incremental-between": "0,1"}).pin_read_view()
    _write(table)
    catalog.alter_table("db.events", [SchemaChange.add_column("extra", AtomicType("STRING"))])
    for pinned in (empty, delta, incremental):
        view = pinned.copy_with_latest_schema()
        assert view.field_names == ["id", "label", "extra"]
        assert view.is_snapshot_pinned()
        assert view.resolve_snapshot() == pinned.resolve_snapshot()
        assert _read(view, ["id"]) == {"id": [] if pinned is empty else [7]}


def test_catalog_refresh_requires_current_views_of_the_same_table(catalog):
    table = catalog.get_table("db.events")
    _write(table)
    for view in (table.pin_read_view(), table.copy({"scan.snapshot-id": "1"})):
        with pytest.raises(ValueError, match="pinned|historical"):
            view.copy_with_latest_schema(table)
        with pytest.raises(ValueError, match="pinned|historical"):
            table.copy_with_latest_schema(view)
    catalog.create_table("db.other", Schema.from_pyarrow_schema(pa.schema([("id", pa.int32())])), False)
    with pytest.raises(ValueError, match="same table and branch"):
        table.copy_with_latest_schema(catalog.get_table("db.other"))


def test_format_table_as_merge_source(catalog, tmp_path):
    from pypaimon.table.data_evolution_merge_into import WhenNotMatched

    schema = Schema.from_pyarrow_schema(
        pa.schema([("id", pa.int32()), ("label", pa.string())]),
        options={"row-tracking.enabled": "true", "data-evolution.enabled": "true"})
    catalog.create_table("db.target", schema, False)
    target = catalog.get_table("db.target")
    base = catalog.get_table("db.events")
    source = FormatTable(base.file_io, base.identifier, python_schema(base), str(tmp_path / "source"), Format.PARQUET)
    _write(source)
    # A manually constructed FormatTable is a Python source.
    if is_rust_table(target):
        with pytest.raises(ValueError, match="same execution backend"):
            target.new_batch_write_builder().new_update().merge_into(
                source, on=["id"], when_not_matched=[WhenNotMatched(insert="*")])
        target = CatalogFactory.create({
            "warehouse": str(tmp_path / "warehouse"), "native.enabled": False,
        }).get_table("db.target")
    builder = target.new_batch_write_builder()
    messages = builder.new_update().merge_into(
        source, on=["id"], when_not_matched=[WhenNotMatched(insert="*")])
    commit = builder.new_commit()
    try:
        commit.commit(messages)
    finally:
        commit.close()
    assert _read(target, ["id", "label"]) == {"id": [7], "label": ["a"]}


def test_pinned_snapshot_and_history(catalog):
    from pypaimon.table.system.system_table_loader import load

    table: Table = catalog.get_table("db.events")
    empty = table.copy_with_snapshot(None)
    _write(table)
    first = table.copy_with_snapshot(table.resolve_snapshot())
    _write(table)
    latest = table.resolve_snapshot()
    assert empty.resolve_snapshot() is None
    assert first.resolve_snapshot().id < latest.id
    assert table.schema_manager.get_schema(latest.schema_id).fields == table.schema().fields
    assert [snap.id for snap in table.snapshot_manager().list_snapshots(limit=1)] == [first.resolve_snapshot().id]
    for view, count in ((empty, 0), (first, 1), (table, 2)):
        builder = load("files", view).new_read_builder()
        assert builder.new_read().to_arrow(builder.new_scan().plan().splits()).num_rows == count


def test_snapshot_and_version_operations(catalog):
    table: Table = catalog.get_table("db.events")
    assert table.latest_snapshot() is None
    with pytest.raises(ValueError, match="Snapshot 1 not found"):
        table.snapshot(1)
    _write(table)
    snapshot = table.latest_snapshot()
    assert table.snapshot(snapshot.id).id == snapshot.id
    assert _read(catalog.get_table("db.events$table_indexes"), ["index_type"]) == {"index_type": []}
    assert _read(catalog.get_table("db.events$manifests"), ["num_added_files"]) == {"num_added_files": [1]}
    assert _read(Table.from_path(table.location()), ["id"]) == {"id": [7]}

    table.create_tag("first", snapshot.id)
    table.create_tag("last")
    assert table.get_tag("first").id == snapshot.id
    table.create_branch("dev", tag_name="first")
    table.create_branch("dev", tag_name="first", ignore_if_exists=True)
    table.create_branch("other")
    table.rename_branch("other", "qa")
    assert set(table.list_branches()) == {"dev", "qa"}
    branch = table.copy({"branch": "dev"})
    assert branch.full_name() == "db.events$branch_dev"
    assert _read(branch, ["id"]) == {"id": [7]}
    table.delete_branches("dev, qa")
    table.delete_tags("first, last")
    assert table.list_tags() == []
    assert table.list_branches() == []


def test_system_table_uses_its_own_schema_and_builder(catalog):
    _write(catalog.get_table("db.events"))
    table: Table = catalog.get_table("db.events$snapshots")
    assert table.name() == "events$snapshots"
    assert table.primary_keys == table.primary_keys() == ["snapshot_id"]
    assert not table.is_primary_key_table
    assert table.field_names == [f.name for f in table.row_type().fields]
    assert _read(table.copy({}), ["snapshot_id"]) == {"snapshot_id": [1]}
    with pytest.raises(NotImplementedError, match="read-only"):
        table.new_batch_write_builder()
    with patch.object(CatalogFactory, "create", return_value=catalog):
        provider = CatalogSplitProvider(table.full_name(), {}, projection=["snapshot_id"])
        assert [f.name for f in provider.read_type()] == ["snapshot_id"]
        assert provider.output_projection() is None
        assert len(provider.splits()) == 1
        assert provider.reader_factory(1)().to_arrow(provider.splits()).to_pydict() == {"snapshot_id": [1]}


@pytest.mark.parametrize("error_type", [OSError, FileNotFoundError])
def test_object_table_listing_error(tmp_path, error_type):
    (tmp_path / "child").mkdir()
    (tmp_path / "visible.txt").write_text("data")
    file_io = LocalFileIO.create()
    table = ObjectTable(file_io, Identifier("db", "objects"), TableSchema(), str(tmp_path))
    builder = table.new_read_builder()
    splits = builder.new_scan().plan().splits()
    list_status = file_io.list_status

    def fail_on_child(path):
        if path.endswith("/child"):
            raise error_type("failed to list child")
        return list_status(path)

    with patch.object(file_io, "list_status", side_effect=fail_on_child):
        if error_type is FileNotFoundError:
            result = builder.new_read().to_arrow(splits)
            assert result.column("path").to_pylist() == ["visible.txt"]
        else:
            with pytest.raises(OSError, match="failed to list child"):
                builder.new_read().to_arrow(splits)


@pytest.mark.parametrize("selection", [
    {"snapshot_id": 123456}, {"tag_name": "missing"},
    {"dynamic_options": {"scan.timestamp-millis": "123456"}},
    {"dynamic_options": {"incremental-between-timestamp": "0,1"}},
    {"dynamic_options": {"incremental-between": "1,2"}},
    {"dynamic_options": {"scan.mode": "latest-delta"}},
])
@pytest.mark.parametrize("kind", ["format", "object"])
def test_ray_provider_rejects_unsupported_time_travel(catalog, tmp_path, selection, kind):
    base = catalog.get_table("db.events")
    if kind == "format":
        table = FormatTable(base.file_io, base.identifier, python_schema(base), str(tmp_path / "fmt"), Format.PARQUET)
        _write(table)
    else:
        table = ObjectTable(base.file_io, base.identifier, TableSchema(), str(tmp_path / "obj"))
    with patch.object(CatalogFactory, "create", return_value=catalog), \
            patch.object(catalog, "get_table", return_value=table):
        provider = CatalogSplitProvider(table.full_name(), {}, **selection)
        with pytest.raises(NotImplementedError, match="time travel"):
            provider.splits()


@pytest.mark.parametrize("as_uri", [False, True])
def test_object_table_relative_paths(tmp_path, as_uri):
    root = tmp_path / "media set%20"
    paths = ["a/frame.jpg", "b/frame.jpg", "b/frame%20.jpg"]
    for path in paths:
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_bytes(b"data")

    location = root.as_uri() if as_uri else str(root)
    table = ObjectTable(LocalFileIO.create(), Identifier("db", "objects"), TableSchema(), location)
    builder = table.new_read_builder().with_projection(["path", "name"])
    rows = builder.new_read().to_arrow(builder.new_scan().plan().splits())
    assert sorted(rows.column("path").to_pylist()) == sorted(paths)
    assert sorted(rows.column("name").to_pylist()) == ["frame%20.jpg", "frame.jpg", "frame.jpg"]


@pytest.mark.parametrize("location, directory", [
    ("file:///", "/a"),
    ("file://localhost/", "/a"),
    ("file://storage-host/media", "/media/a"),
    ("file:///media%20set", "/media%20set/a"),
])
def test_object_table_relative_paths_matching_prefix(location, directory):
    file_io = Mock(spec=LocalFileIO)
    file_io.list_status.side_effect = [
        [pafs.FileInfo(directory, pafs.FileType.Directory)],
        [pafs.FileInfo(directory + "/frame.jpg", pafs.FileType.File)],
    ]
    table = ObjectTable(file_io, Identifier("db", "objects"), TableSchema(), location)
    builder = table.new_read_builder().with_projection(["path"])
    rows = builder.new_read().to_arrow(builder.new_scan().plan().splits())
    assert rows.column("path").to_pylist() == ["a/frame.jpg"]


def test_object_table_relative_paths_without_extra_token_requests(tmp_path):
    from pypaimon.execution.python.rest.rest_token_file_io import RESTTokenFileIO

    root = tmp_path / "media set"
    for directory in ("a", "b"):
        (root / directory).mkdir(parents=True)
        (root / directory / "frame.jpg").write_bytes(b"data")

    identifier = Identifier("db", "images")
    file_io = RESTTokenFileIO(identifier, root.as_uri())
    table = ObjectTable(file_io, identifier, TableSchema(), root.as_uri())
    builder = table.new_read_builder().with_projection(["path"])
    # Resolving the delegate may refresh a token. Only the three directory listings need it.
    with patch.object(file_io, "file_io", side_effect=[LocalFileIO.create()] * 3):
        rows = builder.new_read().to_arrow(builder.new_scan().plan().splits())
    assert sorted(rows.column("path").to_pylist()) == ["a/frame.jpg", "b/frame.jpg"]


def test_object_table_relative_paths_under_mapped_root(tmp_path):
    from pypaimon.execution.python.filesystem.local_file_io import FuseLocalFileIO

    mount = tmp_path / "media set"
    root = mount / "db" / "images"
    root.mkdir(parents=True)
    (root / "frame.jpg").write_bytes(b"data")
    location = mount.as_uri().replace("file:///", "file:/")
    file_io = FuseLocalFileIO(location, str(root))
    table = ObjectTable(file_io, Identifier("db", "images"), TableSchema(), location)
    builder = table.new_read_builder().with_projection(["path"])
    rows = builder.new_read().to_arrow(builder.new_scan().plan().splits())
    assert rows.column("path").to_pylist() == ["frame.jpg"]


@pytest.mark.parametrize("kind", ["format", "object"])
def test_read_checks_catalog_and_mutable_options(catalog, tmp_path, kind):
    base = catalog.get_table("db.events")
    options = {"scan.snapshot-id": "999999"}
    if kind == "format":
        table = FormatTable(base.file_io, base.identifier, python_schema(base), str(tmp_path / "fmt"),
                            Format.PARQUET, options=options)
    else:
        table = ObjectTable(base.file_io, base.identifier, TableSchema(), str(tmp_path / "obj"), options=options)
    with pytest.raises(NotImplementedError, match="time travel"):
        table.new_read_builder().new_scan().plan()
    cleared = table.copy({"scan.snapshot-id": None})
    scan = cleared.new_read_builder().new_scan()
    scan.plan()
    cleared.options()["incremental-to-auto-tag"] = "tag"
    with pytest.raises(NotImplementedError, match="incremental"):
        scan.plan()
