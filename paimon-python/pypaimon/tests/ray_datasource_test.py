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

from contextlib import closing
from dataclasses import replace
from datetime import time
from decimal import Decimal
from typing import Dict, List, Optional
from unittest.mock import Mock, patch

import pyarrow as pa
import pytest
import ray.cloudpickle
from ray.data import DataContext

from pypaimon import CatalogFactory, Schema
from pypaimon.tests.split_utils import python_split
from pypaimon.table.source.split import split_files
from pypaimon.ray.datasource import RayDatasource
from pypaimon.ray.split_provider import CatalogSplitProvider


@pytest.fixture
def catalog_options(tmp_path):
    options = {"warehouse": str(tmp_path)}
    catalog = CatalogFactory.create(options)
    catalog.create_database("default", True)
    data = pa.table({"id": list(range(5))})
    catalog.create_table("default.data", Schema.from_pyarrow_schema(
        data.schema, options={"file.format": "parquet"}), False)
    table = catalog.get_table("default.data")
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    commit = builder.new_commit()
    try:
        writer.write_arrow(data)
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    return options


def test_empty_plan_preserves_ray_projection_schema(tmp_path):
    catalog = CatalogFactory.create({"warehouse": str(tmp_path)})
    catalog.create_database("default", True)
    schema = pa.schema([pa.field("id", pa.int64(), nullable=False)])
    catalog.create_table("default.data", Schema.from_pyarrow_schema(schema), False)
    builder = catalog.get_table("default.data").new_read_builder().with_projection({"key": "id"})
    plan = builder.new_scan().plan()
    read = builder.new_read()
    with patch("ray.data.from_arrow", side_effect=lambda table: table):
        empty = read.to_ray(plan)
        with pytest.raises(ValueError, match="override_num_blocks"):
            read.to_ray(plan, override_num_blocks=0)

    assert empty.num_rows == 0
    assert empty.schema == pa.schema([schema.field("id").with_name("key")])


@pytest.mark.parametrize("limit,task_limit,expected", [
    (None, None, 5), (2, None, 2), (None, 2, 2),
    (4, 2, 2), (2, 4, 2), (0, None, 0), (None, 0, 0),
    (10, None, 5),
])
def test_task_metadata_matches_limited_rows(catalog_options, limit, task_limit, expected):
    source = RayDatasource(CatalogSplitProvider(
        "default.data", catalog_options, limit=limit))
    tasks = source.get_read_tasks(
        1, per_task_row_limit=task_limit, data_context=DataContext.get_current())
    # The native planner can return no splits for a zero scan limit.
    rows = 0
    for task in tasks:
        task = ray.cloudpickle.loads(ray.cloudpickle.dumps(task))
        task_rows = sum(block.num_rows for block in task())
        assert task.metadata.num_rows == task_rows
        rows += task_rows

    assert rows == expected


@pytest.mark.parametrize("index_end,expected", [(0, []), (2, [1, 2])])
def test_task_counts_only_indexed_rows_inside_file_slice(catalog_options, index_end, expected):
    from pypaimon.table.source.indexed_split import IndexedSplit
    from pypaimon.ray.split_provider import PreResolvedSplitProvider
    from pypaimon.table.source.sliced_split import SlicedSplit
    from pypaimon.utils.range import Range

    table = CatalogFactory.create(catalog_options).get_table("default.data")
    builder = table.new_read_builder()
    split, = builder.new_scan().plan().splits()
    split = python_split(split)
    sliced = SlicedSplit(split, {split.files[0].file_name: (1, 4)})
    selected = IndexedSplit(sliced, [Range(0, index_end)])
    provider = PreResolvedSplitProvider(table, [selected], builder.read_type())
    task, = RayDatasource(provider).get_read_tasks(1)
    assert task.metadata.num_rows == len(expected)
    assert [value for block in task() for value in block.column("id").to_pylist()] == expected


@pytest.mark.execution_defaults
def test_task_preserves_captured_plan_after_public_split_access(catalog_options):
    provider = CatalogSplitProvider("default.data", dict(catalog_options, **{"native.enabled": True}))
    source = RayDatasource(provider)
    with patch("pypaimon_rust.Plan.splits",
               side_effect=AssertionError("materialized Python splits")):
        assert source.estimate_inmemory_data_size() > 0
        task, = source.get_read_tasks(1)
        restored = ray.cloudpickle.loads(ray.cloudpickle.dumps(task))
        assert [x for block in restored.read_fn() for x in block["id"].to_pylist()] == list(range(5))

    from pypaimon_rust import Split
    split, = provider.splits()
    assert isinstance(split, Split)
    assert source.estimate_inmemory_data_size() == task.metadata.size_bytes == split.total_size()
    from pypaimon.ray.split_provider import PreResolvedSplitProvider
    splits = provider.splits()
    splits.clear()
    assert source.estimate_inmemory_data_size() == split.total_size()
    selected = RayDatasource(PreResolvedSplitProvider(provider.table(), splits, provider.read_type()))
    assert selected.estimate_inmemory_data_size() == 0
    assert selected.get_read_tasks(1) == []


@pytest.mark.parametrize("resolved", [False, True])
@pytest.mark.parametrize("empty", [False, True])
def test_tasks_honor_overridden_splits(catalog_options, resolved, empty):
    from pypaimon.table.source.indexed_split import IndexedSplit
    from pypaimon.ray.split_provider import PreResolvedSplitProvider
    from pypaimon.utils.range import Range

    class Selected(PreResolvedSplitProvider if resolved else CatalogSplitProvider):
        def splits(self):
            split, = super().splits()
            return [] if empty else [IndexedSplit(python_split(split), [Range(1, 2)])]

    if resolved:
        table = CatalogFactory.create(catalog_options).get_table("default.data")
        builder = table.new_read_builder()
        provider = Selected(table, builder.new_scan().plan(), builder.read_type())
    else:
        provider = Selected("default.data", catalog_options)
    source = RayDatasource(provider)
    tasks = source.get_read_tasks(1)
    if empty:
        assert tasks == []
        assert source.estimate_inmemory_data_size() == 0
    else:
        task, = tasks
        assert [i for batch in task.read_fn() for i in batch["id"].to_pylist()] == [1, 2]
        assert source.estimate_inmemory_data_size() == task.metadata.size_bytes


def test_custom_grouping_receives_public_splits(catalog_options):
    from pypaimon.ray.split_provider import estimate_split_size

    class CustomGroups(RayDatasource):
        def _distribute_splits_into_equal_chunks(self, splits, n_chunks):
            return [sorted(splits, key=estimate_split_size)]

    provider = CatalogSplitProvider("default.data", catalog_options)
    task, = CustomGroups(provider).get_read_tasks(1)
    split, = provider.splits()
    assert task.metadata.size_bytes == sum(file.file_size for file in split_files(split)) > 0
    assert list(task.metadata.input_files) == [file.file_path for file in split_files(split)]


def test_task_metadata_preserves_escaped_partition_paths(rest_catalog):
    import pyarrow.fs as fs
    from pypaimon.ray.split_provider import PreResolvedSplitProvider

    catalog, _ = rest_catalog
    data = pa.table({"id": [1], "p": ["a/b"]})
    catalog.create_table("default.data", Schema.from_pyarrow_schema(data.schema, partition_keys=["p"]), False)
    table = catalog.get_table("default.data")
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(data)
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    builder = table.new_read_builder()
    plan = builder.new_scan().plan()
    task, = RayDatasource(PreResolvedSplitProvider(table, plan, builder.read_type())).get_read_tasks(1)
    path, = task.metadata.input_files
    file_system, local_path = fs.FileSystem.from_uri(path)
    assert file_system.get_file_info(local_path).type == fs.FileType.File
    assert path == split_files(plan.splits()[0])[0].file_path


def test_catalog_task_uses_the_system_tables_reader(catalog_options):
    provider = CatalogSplitProvider("default.data$snapshots", catalog_options, projection=["snapshot_id"])
    task, = RayDatasource(provider).get_read_tasks(1)
    restored = ray.cloudpickle.loads(ray.cloudpickle.dumps(task))
    assert [block.to_pydict() for block in restored()] == [{"snapshot_id": [1]}]


def test_system_table_mapping_uses_sources_even_when_alias_is_a_column(catalog_options):
    def read(projection):
        provider = CatalogSplitProvider("default.data$options", catalog_options, projection=projection)
        task, = RayDatasource(provider).get_read_tasks(1)
        restored = ray.cloudpickle.loads(ray.cloudpickle.dumps(task))
        return pa.concat_tables(list(restored())).to_pydict()

    source = read(["key", "value"])
    assert source["key"] != source["value"]
    assert read({"key": "value", "alias": "value", "option": "key"}) == {
        "key": source["value"], "alias": source["value"], "option": source["key"]}
    with pytest.raises(ValueError, match="missing"):
        read({"key": "missing"})


def test_format_time_mapping_keeps_precision_on_worker(tmp_path):
    from pypaimon.tests.format_write_execution_test import _table

    data = pa.table({"id": [1], "clock": [time(1, 2, 3, 123456)]})
    table = _table(tmp_path, schema=Schema.from_pyarrow_schema(data.schema))
    with patch.object(CatalogFactory, "create") as create:
        create.return_value.get_table.return_value = table
        projection = {"id": "clock"}
        empty = CatalogSplitProvider("default.data", {}, projection=projection)
        assert not empty.splits()
        expected_schema = empty.arrow_schema()
        builder = table.new_batch_write_builder()
        with closing(builder.new_write()) as writer, closing(builder.new_commit()) as commit:
            writer.write_arrow(data)
            commit.commit(writer.prepare_commit())
        provider = CatalogSplitProvider("default.data", {}, projection=projection)
        task, = RayDatasource(provider).get_read_tasks(1)
    restored = ray.cloudpickle.loads(ray.cloudpickle.dumps(task))
    block, = restored()
    assert block.schema == expected_schema
    assert block.to_pydict() == {"id": data["clock"].to_pylist()}


def test_format_decimal_partition_uses_typed_equality(tmp_path):
    from pypaimon.tests.format_write_execution_test import _table

    schema = pa.schema([('id', pa.int64()), ('pt', pa.decimal128(9, 2))])
    table = _table(tmp_path, pa_schema=schema)
    builder = table.new_batch_write_builder()
    with closing(builder.new_write()) as writer, closing(builder.new_commit()) as commit:
        writer.write_arrow(pa.table({'id': [1, 2], 'pt': [Decimal('1.00'), Decimal('2.00')]}, schema=schema))
        commit.commit(writer.prepare_commit())
    predicate = table.new_read_builder().new_predicate_builder().equal('pt', Decimal('1'))
    with patch.object(CatalogFactory, 'create') as create:
        create.return_value.get_table.return_value = table
        provider = CatalogSplitProvider('default.data', {}, predicate=predicate, projection=['id'])
        assert len(provider.splits()) == 1
        task, = RayDatasource(provider).get_read_tasks(1)
    assert [block.to_pydict() for block in task()] == [{'id': [1]}]


def test_filter_keeps_unknown_row_count_with_limit(catalog_options):
    table = CatalogFactory.create(catalog_options).get_table("default.data")
    predicate = table.new_read_builder().new_predicate_builder().greater_than("id", 1)
    source = RayDatasource(CatalogSplitProvider(
        "default.data", catalog_options, predicate=predicate, limit=2))
    task = source.get_read_tasks(1, per_task_row_limit=1)[0]

    assert task.metadata.num_rows is None
    assert sum(block.num_rows for block in task()) == 1


def test_ray_limit_is_applied_inside_worker_reader(catalog_options):
    source = RayDatasource(CatalogSplitProvider("default.data", catalog_options, limit=4))
    task = source.get_read_tasks(1, per_task_row_limit=2)[0]
    TableRead = type(CatalogFactory.create(catalog_options).get_table("default.data").new_read_builder().new_read())
    original = TableRead.to_arrow_batch_reader
    limits = []

    def track_reader(read, splits):
        limits.append(read.limit)
        return original(read, splits)

    with patch.object(TableRead, "to_arrow_batch_reader", track_reader):
        assert sum(block.num_rows for block in task()) == 2
    assert limits == [2]


def test_read_task_aligns_map_after_take():
    values = pa.array([[('key', 'value')], None], pa.map_(pa.large_string(), pa.large_string()))
    data = pa.table({'m': values.take([0, 0, 1])})
    schema = pa.schema([('m', pa.map_(pa.string(), pa.string()))])
    provider = Mock()
    provider.splits.return_value = [object()]
    provider.arrow_schema.return_value = schema
    read = Mock()
    read.to_arrow_batch_reader.return_value = data.to_reader()
    provider.reader_factory.return_value = lambda: read

    task, = RayDatasource(provider).get_read_tasks(1)
    block, = task.read_fn()
    assert block.schema == schema
    assert block.to_pylist() == data.to_pylist()


@pytest.mark.parametrize("finish", ["exhausted", "cancelled", "failed", "empty"])
@pytest.mark.parametrize("fail_close", [False, True])
def test_worker_closes_batch_reader(catalog_options, finish, fail_close):
    source = RayDatasource(CatalogSplitProvider("default.data", catalog_options))
    task = source.get_read_tasks(1)[0]
    batch = pa.record_batch([pa.array([0, 1])], names=["id"])
    read_error = RuntimeError("read failed")
    close_error = OSError("close failed") if fail_close else None
    batches = [batch, StopIteration()]
    if finish == "failed":
        batches = [batch, read_error]
    elif finish == "empty":
        batches = [StopIteration()]
    reader = Mock()
    reader.read_next_batch.side_effect = batches
    reader.close.side_effect = close_error

    TableRead = type(CatalogFactory.create(catalog_options).get_table("default.data").new_read_builder().new_read())
    with patch.object(TableRead, "to_arrow_batch_reader", return_value=reader):
        blocks = task.read_fn()
        if finish == "cancelled":
            assert next(blocks).num_rows == 2
            consume = blocks.close
        else:
            consume = lambda: list(blocks)

        expected_error = read_error if finish == "failed" else close_error
        if expected_error is not None:
            with pytest.raises(type(expected_error)) as exc_info:
                consume()
            assert exc_info.value is expected_error
        else:
            result = consume()
            if finish != "cancelled":
                assert sum(block.num_rows for block in result) == (0 if finish == "empty" else 2)
        reader.close.assert_called_once_with()


def test_indexed_split_task_metadata(catalog_options: Dict[str, str]) -> None:
    from pypaimon.table.source.indexed_split import IndexedSplit
    from pypaimon.ray.datasource import estimate_split_size
    from pypaimon.ray.split_provider import PreResolvedSplitProvider
    from pypaimon.utils.range import Range

    table = CatalogFactory.create(catalog_options).get_table("default.data")
    builder = table.new_read_builder()
    base, = builder.new_scan().plan().splits()
    base = python_split(base)
    small = IndexedSplit(base, [Range(0, 0)])
    full = IndexedSplit(base, [Range(0, 4)])
    source = RayDatasource(PreResolvedSplitProvider(table, [small, full], builder.read_type()))
    selected_bytes = (base.file_size + 4) // 5
    assert estimate_split_size(IndexedSplit(base, [])) == 0
    assert source.estimate_inmemory_data_size() == selected_bytes + base.file_size
    tasks = source.get_read_tasks(2)
    assert {(t.metadata.num_rows, t.metadata.size_bytes) for t in tasks} == {(1, selected_bytes), (5, base.file_size)}


@pytest.mark.parametrize("first_row_id,sizes", [(None, [3645]), (0, [3645]), (0, [1645, 2000])])
def test_indexed_split_size_before_deletions(
    catalog_options: Dict[str, str], first_row_id: Optional[int], sizes: List[int]
) -> None:
    from pypaimon.table.source.indexed_split import IndexedSplit
    from pypaimon.ray.datasource import estimate_split_size
    from pypaimon.table.source.split import DataSplit
    from pypaimon.table.source.deletion_file import DeletionFile
    from pypaimon.utils.range import Range

    table = CatalogFactory.create(catalog_options).get_table("default.data")
    original = python_split(table.new_read_builder().new_scan().plan().splits()[0])
    files = [replace(original.files[0], file_size=size, first_row_id=first_row_id, row_count=1000) for size in sizes]
    dvs = [DeletionFile("dv", i * 16, 16, 999 if i == 0 else 0) for i in range(len(files))]
    base = DataSplit(files, original.partition, original.bucket, raw_convertible=first_row_id is None,
                     data_deletion_files=dvs)
    assert base.merged_row_count() == 1
    assert estimate_split_size(IndexedSplit(base, [Range(999, 999)])) == 4


def test_skewed_lookup_tasks_read_the_selected_rows(catalog_options: Dict[str, str]) -> None:
    from pypaimon.table.source.indexed_split import IndexedSplit
    from pypaimon.ray.split_provider import PreResolvedSplitProvider
    from pypaimon.table.source.split import Split
    from pypaimon.utils.range import Range

    table = CatalogFactory.create(catalog_options).get_table("default.data").copy({
        "source.split.target-size": "1 b", "source.split.open-file-cost": "1 b"})
    for start, stop in [(5, 45), (45, 125), (125, 285)]:
        builder = table.new_batch_write_builder()
        with closing(builder.new_write()) as writer, closing(builder.new_commit()) as commit:
            writer.write_arrow(pa.table({"id": list(range(start, stop))}))
            commit.commit(writer.prepare_commit())

    read = table.new_read_builder()
    splits = sorted(map(python_split, read.new_scan().plan().splits()), key=lambda split: split.row_count)
    assert [split.row_count for split in splits] == [5, 40, 80, 160]
    assert splits[0].file_size < min(split.file_size for split in splits[1:])
    # All five rows of the smallest file are selected, but only the two ends of each larger file.
    selected: List[Split] = [IndexedSplit(splits[0], [Range(0, 4)])]
    for split in splits[1:]:
        selected.append(IndexedSplit(split, [Range(0, 0), Range(split.row_count - 1, split.row_count - 1)]))
    tasks = RayDatasource(PreResolvedSplitProvider(table, selected, read.read_type())).get_read_tasks(2)
    groups = []
    for task in tasks:
        ids = sorted(i for block in task() for i in block.column("id").to_pylist())
        assert task.metadata.num_rows == len(ids)
        groups.append(ids)
    assert sorted(groups) == [[0, 1, 2, 3, 4], [5, 44, 45, 124, 125, 284]]


def test_size_uses_union_of_row_ids_across_column_files(catalog_options: Dict[str, str]) -> None:
    from pypaimon.table.source.indexed_split import IndexedSplit
    from pypaimon.ray.datasource import estimate_split_size
    from pypaimon.table.source.split import DataSplit
    from pypaimon.utils.range import Range

    table = CatalogFactory.create(catalog_options).get_table("default.data")
    original = python_split(table.new_read_builder().new_scan().plan().splits()[0])
    # Rows 105..107 occur in both column files. The third file leaves a gap after 111.
    files = [replace(original.files[0], first_row_id=start, row_count=count, file_size=size)
             for start, count, size in [(100, 8, 80), (105, 7, 70), (200, 4, 11)]]
    base = DataSplit(files, original.partition, original.bucket)
    assert base.merged_row_count() == 16
    # Three selected rows out of sixteen, rounded up to the next whole byte.
    assert estimate_split_size(IndexedSplit(base, [Range(100, 100), Range(200, 201)])) == 31


@pytest.mark.execution_defaults
def test_explicit_native_split_list_uses_plan_for_ray_tasks(catalog_options):
    from pypaimon.ray.split_provider import PreResolvedSplitProvider
    from pypaimon_rust import Plan

    provider = CatalogSplitProvider("default.data", dict(catalog_options, **{"native.enabled": True}))
    splits = provider.splits() * 4
    selected = PreResolvedSplitProvider(provider.table(), splits, provider.read_type())
    assert isinstance(selected.read_input(), Plan)
    assert len(selected.splits()) == len(splits)
    with patch("pypaimon.ray.split_provider.estimate_split_size", side_effect=AssertionError("Python sizing")):
        tasks = RayDatasource(selected).get_read_tasks(2)
    assert len(tasks) == 2
    assert sum(task.metadata.num_rows for task in tasks) == 20
    assert sum(task.metadata.size_bytes for task in tasks) == sum(split.total_size() for split in splits)

    selected.splits().clear()
    assert not selected.read_input()
    assert RayDatasource(selected).estimate_inmemory_data_size() == 0
    assert RayDatasource(selected).get_read_tasks(2) == []
