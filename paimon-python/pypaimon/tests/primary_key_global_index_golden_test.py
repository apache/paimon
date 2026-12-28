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
import os
import pickle
import sys
import tarfile

import pytest

from pypaimon.tests.commit_utils import python_messages
from pypaimon.table.source.split import split_files
from pypaimon.table.table_factory import is_rust_table
from pypaimon.execution.python.read.search.vector_scoring import _PreparedQuery, _compute_score
from pypaimon.catalog.catalog_factory import CatalogFactory
from pypaimon.utils.range import Range


GOLDEN_ARCHIVE = os.path.join(
    os.path.dirname(__file__), "resources", "pk_global_index_golden.tar.gz")


@pytest.fixture(scope="module")
def catalog(tmp_path_factory):
    return _golden_catalog(tmp_path_factory.mktemp("pk_global_index_golden"))


@pytest.fixture(scope="module")
def python_catalog(tmp_path_factory):
    # Python scoring tests exercise the scalar and vectorized implementations directly.
    return _golden_catalog(tmp_path_factory.mktemp("pk_global_index_python"), **{"native.enabled": False})


def _golden_catalog(warehouse, **options):
    with tarfile.open(GOLDEN_ARCHIVE, "r:gz") as archive:
        if sys.version_info >= (3, 12):
            archive.extractall(warehouse, filter="data")
        else:
            archive.extractall(warehouse)
    return CatalogFactory.create({"warehouse": str(warehouse), **options})


def _read_search_result(table, result):
    read_builder = table.new_read_builder()
    plan = read_builder.new_scan().with_global_index_result(result).plan()
    return read_builder.new_read().to_arrow(plan.splits())


def _require_native(module):
    try:
        __import__(module)
    except (ImportError, OSError) as exc:
        pytest.skip("%s native dependency is unavailable: %s" % (module, exc))


def test_java_primary_key_scalar_indexes(catalog):
    table = catalog.get_table("default.test_pk_global_index_golden")

    name_read = table.new_read_builder()
    name_read.with_filter(
        name_read.new_predicate_builder().equal("name", "name-4"))
    name_result = name_read.new_read().to_arrow(name_read.new_scan().plan().splits())
    assert name_result.column("id").to_pylist() == [4]

    category_read = table.new_read_builder()
    category_read.with_filter(
        category_read.new_predicate_builder().equal("category", "odd"))
    category_result = category_read.new_read().to_arrow(
        category_read.new_scan().plan().splits())
    assert sorted(category_result.column("id").to_pylist()) == [1, 3, 5]


@pytest.mark.parametrize("refine", [False, True])
def test_primary_key_indexed_and_raw_rows_share_persisted_metric(tmp_path, refine):
    _require_native("paimon_vindex")
    table = _golden_catalog(tmp_path).get_table("default.test_pk_vector_golden").copy({
        "ivf-flat.metric": "inner_product",
        "vector-index.search-mode": "full",
    })
    _append_unindexed_vector(table)
    predicate = table.new_read_builder().new_predicate_builder().is_in("id", [2, 5])
    query = [0.1, 0., 0., 0.]
    single = table.new_vector_search_builder().with_query_vector(query)
    batch = table.new_batch_vector_search_builder().with_query_vectors([query])
    for search in (single, batch):
        search.with_vector_column("embedding").with_filter(predicate).with_limit(2)
        if refine:
            search.with_option("ivf.refine_factor", "2")
    plan = batch.new_vector_search_scan().scan()
    planned = batch.new_batch_vector_search_read().read_batch_plan(plan)
    for result in [single.execute_local(), *batch.execute_batch_local(), *planned]:
        assert sorted(_read_search_result(table, result).column("id").to_pylist()) == [2, 5]
        scores = [p[4] for p in result.positions()] if is_rust_table(table) else [p.score for p in result.positions]
        assert scores == pytest.approx([0.09, 0.0])


def _append_unindexed_vector(table):
    from contextlib import closing

    import pyarrow as pa

    builder = table.new_batch_write_builder()
    with closing(builder.new_write()) as writer, closing(builder.new_commit()) as commit:
        writer.write_arrow(pa.table({
            "id": pa.array([5], pa.int32()),
            "embedding": pa.array([[0., 1., 0., 0.]], pa.list_(pa.float32(), 4)),
        }))
        messages = python_messages(writer.prepare_commit())
        # Simulate an uncovered compacted file alongside the Java IP index.
        messages[0].new_files[0].level = 1
        messages[0].new_files[0].file_source = 1
        commit.commit(messages)


@pytest.mark.parametrize("refine", [False, True])
def test_java_primary_key_vector_index(catalog, refine):
    _require_native("paimon_vindex")
    table = catalog.get_table("default.test_pk_vector_golden")
    search = (table.new_vector_search_builder()
              .with_vector_column("embedding")
              .with_query_vector([1.0, 0.0, 0.0, 0.0])
              .with_limit(2))
    if refine:
        search.with_option("ivf.refine_factor", "2")
    result = search.execute_local()
    rows = _read_search_result(table, result)
    assert sorted(rows.column("id").to_pylist()) == [1, 2]

    predicate = table.new_read_builder().new_predicate_builder().equal("id", 3)
    filtered = (table.new_vector_search_builder()
                .with_vector_column("embedding")
                .with_query_vector([1.0, 0.0, 0.0, 0.0])
                .with_filter(predicate)
                .with_limit(2)
                .execute_local())
    filtered_rows = _read_search_result(table, filtered)
    assert filtered_rows.column("id").to_pylist() == [3]


@pytest.mark.execution_defaults
def test_primary_key_hybrid_rejects_physical_hits_from_another_branch(tmp_path):
    from pypaimon.common.identifier import Identifier

    catalog = _golden_catalog(tmp_path, **{"native.enabled": True})
    name = "test_pk_vector_golden"
    options = {"ivf-flat.metric": "inner_product", "vector-index.search-mode": "full"}
    main = catalog.get_table("default." + name).copy(options)
    main.create_tag("base")
    main.create_branch("other", tag_name="base")
    other = catalog.get_table(Identifier("default", name, branch="other")).copy(options)

    def hit(table):
        _append_unindexed_vector(table)
        pb = table.new_read_builder().new_predicate_builder()
        search = (table.new_hybrid_search_builder().with_limit(3)
                  .add_vector_route("embedding", [0., 1., 0., 0.], 3).with_filter(pb.equal("id", 5)))
        route, = search.route_builders()
        return search, search.to_route_result(route, route.execute())

    search, left = hit(main)
    _, right = hit(other)
    assert left.result().snapshot_id() == right.result().snapshot_id()
    for foreign in (right, pickle.loads(pickle.dumps(right))):
        with pytest.raises(Exception, match="same table and branch"):
            search.rank([left, foreign])
        with pytest.raises(Exception, match="same table and branch"):
            _read_search_result(main, foreign.result())


@pytest.mark.execution_defaults
def test_primary_key_full_text_data_filter_is_rejected_for_all_routes(tmp_path):
    catalog = _golden_catalog(tmp_path, **{"native.enabled": True})
    table = catalog.get_table("default.test_pk_full_text_golden")
    predicate = table.new_read_builder().new_predicate_builder().equal("id", 1)
    query = json.dumps({"match": {"query": "Paimon"}})

    def hybrid():
        return table.new_hybrid_search_builder().with_limit(2).add_full_text_route("content", query, 2)

    match = "non-partition"
    with pytest.raises(NotImplementedError, match=match):
        hybrid().with_filter(predicate).execute_local()
    with pytest.raises(NotImplementedError, match=match):
        hybrid().with_filter(predicate).route_builders()
    with pytest.raises(NotImplementedError, match=match):
        hybrid().route_builders()[0].search_builder().with_filter(predicate)
    with pytest.raises(NotImplementedError, match=match):
        table.new_full_text_search_builder().with_query("content", query).with_limit(2).with_filter(
            predicate).execute_local()


@pytest.mark.execution_defaults
def test_primary_key_hybrid_phases_keep_physical_hits(tmp_path):
    from pypaimon.multimodal import MultimodalTable
    from pypaimon.multimodal.table import vector_route

    catalog = _golden_catalog(tmp_path, **{"native.enabled": True})
    name = "default.test_pk_vector_golden"
    table = catalog.get_table(name)
    query = [1., 0., 0., 0.]
    search = table.new_hybrid_search_builder().with_limit(2).add_vector_route("embedding", query, 2)
    route, = search.route_builders()
    result = search.rank([search.to_route_result(route, route.execute())])
    for found in (result, search.execute_local()):
        assert sorted(_read_search_result(table, found)["id"].to_pylist()) == [1, 2]
    rows = MultimodalTable(catalog, name, table).search_hybrid([vector_route("embedding", query)]).limit(2)
    assert sorted(rows.to_arrow()["id"].to_pylist()) == [1, 2]


@pytest.mark.parametrize("deleted,cardinality,ranges,expected,reads", [
    ([0, 1, 2, 3], 4, None, (), 0),
    ([1, 3], 2, None, (Range(0, 0), Range(2, 2)), 1),
    ([0], None, (Range(2, 3), Range(0, 0)), (Range(2, 2),), 1),
    ([1, 3], 2, (Range(1, 1), Range(3, 3)), (), 1),
    ([0, 1, 2, 3], None, None, (), 1),
    ([1, 3], 2, (), (), 0),
    ([], 0, (Range(0, 0), Range(2, 3)), (Range(0, 0), Range(2, 2)), 0),
    ([], 0, None, (Range(0, 2),), 0),
])
def test_primary_key_vector_pre_filter_deletion_reads(
        python_catalog, tmp_path, deleted, cardinality, ranges, expected, reads):
    from dataclasses import replace
    from unittest.mock import patch
    from pypaimon.execution.python.deletionvectors.bitmap_deletion_vector import BitmapDeletionVector
    from pypaimon.execution.python.deletionvectors.deletion_vector import DeletionVector
    from pypaimon.execution.python.read.search.primary_key_vector_scan import _residual_row_ranges
    from pypaimon.table.source.split import DataSplit
    from pypaimon.table.source.deletion_file import DeletionFile

    table = python_catalog.get_table("default.test_pk_vector_golden").copy({"read.batch-size": "2"})
    builder = table.new_read_builder()
    source, = builder.new_scan().plan().splits()
    file, = source.files
    vector = BitmapDeletionVector()
    for position in deleted:
        vector.delete(position)
    data = vector.serialize()
    path = tmp_path / "deleted.dv"
    path.write_bytes(data)
    deletion = DeletionFile(str(path), 0, int.from_bytes(data[:4], "big"), cardinality)
    if not expected:
        # No predicate column should be read for an excluded file.
        file = replace(file, file_path=str(tmp_path / "missing.parquet"))
    split = DataSplit([file], source.partition, source.bucket, True, [deletion])

    # IDs 1 through 4 occupy physical positions 0 through 3.
    predicate = builder.new_predicate_builder().less_than("id", 4)
    candidates = {} if ranges is None else {file.file_name: ranges}
    with patch.object(DeletionVector, "read", wraps=DeletionVector.read) as read:
        assert _residual_row_ranges(table, predicate, split, candidates) == {file.file_name: expected}
    assert read.call_count == reads
    assert split.data_deletion_files == [deletion]


@pytest.fixture
def vector_table_with_deletions(python_catalog, tmp_path):
    from unittest.mock import patch
    from pypaimon.execution.python.deletionvectors.bitmap_deletion_vector import BitmapDeletionVector
    from pypaimon.execution.python.read.scanner.file_scanner import FileScanner
    from pypaimon.table.source.deletion_file import DeletionFile

    table = python_catalog.get_table("default.test_pk_vector_golden")
    source, = table.new_read_builder().new_scan().plan().splits()
    file, = source.files
    # The four IDs are in key order. The two sections delete alternate rows.
    path = tmp_path / "deletions.dv"
    deletions = []
    with path.open("wb") as stream:
        for positions in ((1, 3), (0, 2)):
            vector = BitmapDeletionVector()
            for position in positions:
                vector.delete(position)
            data = vector.serialize()
            length = int.from_bytes(data[:4], "big")
            deletions.append(DeletionFile(str(path), stream.tell(), length, len(positions)))
            stream.write(data)
    mapping = {((), source.bucket): {file.file_name: deletions[0]}}
    with patch.object(FileScanner, "_deletion_files_map", return_value=mapping):
        yield table, deletions


def _filtered_vector_builder(table, lower_bound, batch):
    queries = [[1., 0., 0., 0.], [0., 1., 0., 0.]]
    predicate = table.new_read_builder().new_predicate_builder().greater_or_equal("id", lower_bound)
    if batch:
        builder = table.new_batch_vector_search_builder().with_query_vectors(queries)
    else:
        builder = table.new_vector_search_builder().with_query_vector(queries[0])
    return builder.with_vector_column("embedding").with_filter(predicate).with_limit(4)


def _read_vector_plan(builder, plan, batch):
    if batch:
        return builder.new_batch_vector_search_read().read_batch_plan(plan)
    return [builder.new_vector_search_read().read_plan(plan)]


@pytest.mark.parametrize("batch", [False, True])
@pytest.mark.parametrize("cardinality", [2, None])
@pytest.mark.parametrize("lower_bound,expected", [
    (1, [[(0, 1.), (2, 0.)], [(2, 1.), (0, 0.)]]),
    (2, [[(2, 0.)], [(2, 1.)]]),
    (4, [[], []]),
])
def test_primary_key_vector_index_reuses_pre_filter_deletions(
        vector_table_with_deletions, batch, cardinality, lower_bound, expected):
    from unittest.mock import patch
    from pypaimon.execution.python.deletionvectors.deletion_vector import DeletionVector

    _require_native("paimon_vindex")
    table, deletions = vector_table_with_deletions
    deletions[0].cardinality = cardinality
    builder = _filtered_vector_builder(table, lower_bound, batch)
    with patch.object(DeletionVector, "read", wraps=DeletionVector.read) as read:
        plan = builder.new_vector_search_scan().scan()
        read.assert_called_once_with(table.file_io, deletions[0])
        read.reset_mock()
        results = _read_vector_plan(builder, plan, batch)
        read.assert_not_called()

    assert plan.splits()[0].data_split.data_deletion_files == [deletions[0]]
    assert len(results) == (2 if batch else 1)
    for result, ranked in zip(results, expected):
        assert [(p.row_position, p.score) for p in result.positions] == ranked
        if ranked:
            assert result.splits[0].data_split().data_deletion_files == [deletions[0]]
            ids = sorted(position + 1 for position, _ in ranked)
            assert _read_search_result(table, result).column("id").to_pylist() == ids


@pytest.mark.parametrize("batch", [False, True])
@pytest.mark.parametrize("mode,lower_bound,expected", [
    ("fast", 1, [(0, 0), (0, 2)]),
    ("full", 1, [(0, 0), (0, 2), (1, 1), (1, 3)]),
    ("detail", 4, [(1, 3)]),  # No index hits. Probe the raw file before loading the index metric.
])
def test_primary_key_vector_mixed_coverage_reuses_pre_filter_deletions(
        vector_table_with_deletions, batch, mode, lower_bound, expected):
    from unittest.mock import call, patch
    from pypaimon.execution.python.deletionvectors.deletion_vector import DeletionVector
    from pypaimon.execution.python.read.scanner.file_scanner import FileScanner
    from pypaimon.execution.python.read.plan import Plan
    from pypaimon.table.source.split import DataSplit

    _require_native("paimon_vindex")
    table, deletions = vector_table_with_deletions
    table = table.copy({"vector-index.search-mode": mode})
    indexed, = table.new_read_builder().new_scan().plan().splits()
    # The second bucket reads the same Parquet file with the other DV and no index.
    raw = DataSplit(indexed.files, indexed.partition, 1, True, [deletions[1]])
    builder = _filtered_vector_builder(table, lower_bound, batch)
    with patch.object(DeletionVector, "read", wraps=DeletionVector.read) as read:
        with patch.object(FileScanner, "scan", return_value=Plan([indexed, raw])):
            plan = builder.new_vector_search_scan().scan()
        assert read.call_args_list == [call(table.file_io, dv) for dv in deletions]
        if mode == "full":
            # Widen the raw range to include deleted positions. The cached DV must still apply.
            plan.splits()[1].row_ranges_by_file[raw.files[0].file_name] = (Range(0, 3),)
        read.reset_mock()
        results = _read_vector_plan(builder, plan, batch)
        read.assert_not_called()
    if mode == "fast":
        assert deletions[1] not in plan.preloaded
    assert len(results) == (2 if batch else 1)
    for result in results:
        assert sorted((p.bucket, p.row_position) for p in result.positions) == expected


@pytest.mark.parametrize("batch", [False, True])
@pytest.mark.parametrize("bitmap64_bucket", [0, 1], ids=["indexed", "exact"])
def test_primary_key_vector_rereads_only_64_bit_deletions(
        vector_table_with_deletions, tmp_path, batch, bitmap64_bucket):
    from unittest.mock import call, patch
    from pypaimon.execution.python.deletionvectors.deletion_vector import DeletionVector
    from pypaimon.execution.python.read.scanner.file_scanner import FileScanner
    from pypaimon.execution.python.read.plan import Plan
    from pypaimon.table.source.split import DataSplit
    from pypaimon.table.source.deletion_file import DeletionFile
    from pypaimon.tests.deletion_vector_bitmap64_test import _bitmap64_entry

    _require_native("paimon_vindex")
    pyroaring = pytest.importorskip("pyroaring", minversion="1.0.0")
    table, deletions = vector_table_with_deletions
    table = table.copy({"vector-index.search-mode": "full"})
    # Replace one section with a 64-bit DV deleting the same positions.
    positions = (1, 3) if bitmap64_bucket == 0 else (0, 2)
    path = tmp_path / "deletions64.dv"
    data = _bitmap64_entry(pyroaring.BitMap64(positions).serialize())
    path.write_bytes(data)
    dv64 = DeletionFile(str(path), 0, len(data), len(positions))
    deletions[bitmap64_bucket] = dv64
    indexed, = table.new_read_builder().new_scan().plan().splits()
    indexed.data_deletion_files = [deletions[0]]
    raw = DataSplit(indexed.files, indexed.partition, 1, True, [deletions[1]])
    builder = _filtered_vector_builder(table, 1, batch)
    with patch.object(DeletionVector, "read", wraps=DeletionVector.read) as read:
        with patch.object(FileScanner, "scan", return_value=Plan([indexed, raw])):
            plan = builder.new_vector_search_scan().scan()
        assert read.call_args_list == [call(table.file_io, dv) for dv in deletions]
        assert set(plan.preloaded) == {deletions[1 - bitmap64_bucket]}
        read.reset_mock()
        results = _read_vector_plan(builder, plan, batch)
        read.assert_called_once_with(table.file_io, dv64)
    assert len(results) == (2 if batch else 1)
    for result in results:
        assert sorted((p.bucket, p.row_position) for p in result.positions) == [(0, 0), (0, 2), (1, 1), (1, 3)]


@pytest.mark.parametrize("batch", [False, True])
def test_primary_key_vector_fast_reserves_cache_for_indexed_files(
        vector_table_with_deletions, monkeypatch, batch):
    from unittest.mock import call, patch
    from pypaimon.execution.python.deletionvectors.deletion_vector import DeletionVector
    from pypaimon.execution.python.read.scanner.file_scanner import FileScanner
    from pypaimon.execution.python.read.search import primary_key_vector_scan
    from pypaimon.execution.python.read.plan import Plan
    from pypaimon.table.source.split import DataSplit

    _require_native("paimon_vindex")
    table, deletions = vector_table_with_deletions
    table = table.copy({"vector-index.search-mode": "fast"})
    indexed, = table.new_read_builder().new_scan().plan().splits()
    raw = DataSplit(indexed.files, indexed.partition, 1, True, [deletions[1]])
    builder = _filtered_vector_builder(table, 1, batch)
    # Pre-filter the uncovered bucket first. Only one DV fits in the cache.
    monkeypatch.setattr(primary_key_vector_scan, "_DV_CACHE_BYTES", 1024)
    with patch.object(DeletionVector, "read", wraps=DeletionVector.read) as read:
        with patch.object(FileScanner, "scan", return_value=Plan([raw, indexed])):
            plan = builder.new_vector_search_scan().scan()
        assert read.call_args_list == [call(table.file_io, deletions[1]), call(table.file_io, deletions[0])]
        read.reset_mock()
        results = _read_vector_plan(builder, plan, batch)
        read.assert_not_called()
    assert set(plan.preloaded) == {deletions[0]}
    assert len(results) == (2 if batch else 1)
    for result in results:
        assert sorted((p.bucket, p.row_position) for p in result.positions) == [(0, 0), (0, 2)]


@pytest.mark.parametrize("batch", [False, True])
@pytest.mark.parametrize("budget,cached", [(1023, 0), (1024, 1)])
def test_primary_key_vector_pre_filter_cache_budget(
        vector_table_with_deletions, monkeypatch, batch, budget, cached):
    from unittest.mock import call, patch
    from pypaimon.execution.python.deletionvectors.deletion_vector import DeletionVector
    from pypaimon.execution.python.read.scanner.file_scanner import FileScanner
    from pypaimon.execution.python.read.search import primary_key_vector_scan
    from pypaimon.execution.python.read.plan import Plan
    from pypaimon.table.source.split import DataSplit

    _require_native("paimon_vindex")
    table, deletions = vector_table_with_deletions
    table = table.copy({"vector-index.search-mode": "full"})
    indexed, = table.new_read_builder().new_scan().plan().splits()
    raw = DataSplit(indexed.files, indexed.partition, 1, True, [deletions[1]])
    builder = _filtered_vector_builder(table, 1, batch)
    # Both buckets share the same budget, with a minimum charge of 1 KiB per DV.
    monkeypatch.setattr(primary_key_vector_scan, "_DV_CACHE_BYTES", budget)
    with patch.object(FileScanner, "scan", return_value=Plan([indexed, raw])):
        plan = builder.new_vector_search_scan().scan()
    expected_reads = [call(table.file_io, dv) for dv in deletions[cached:]]
    for _ in range(2):
        with patch.object(DeletionVector, "read", wraps=DeletionVector.read) as read:
            results = _read_vector_plan(builder, plan, batch)
            assert read.call_args_list == expected_reads
        assert len(results) == (2 if batch else 1)
        for result in results:
            assert sorted((p.bucket, p.row_position) for p in result.positions) == [(0, 0), (0, 2), (1, 1), (1, 3)]


@pytest.mark.parametrize("budget,cache_sparse", [(1024, False), (4096, False), (8192, True)])
def test_primary_key_vector_pre_filter_sparse_dv_budget(
        vector_table_with_deletions, tmp_path, monkeypatch, budget, cache_sparse):
    from dataclasses import replace
    from unittest.mock import patch
    from pypaimon.execution.python.deletionvectors.bitmap_deletion_vector import BitmapDeletionVector
    from pypaimon.execution.python.read.scanner.file_scanner import FileScanner
    from pypaimon.execution.python.read.search import primary_key_vector_scan
    from pypaimon.table.source.indexed_split import IndexedSplit
    from pypaimon.execution.python.read.plan import Plan
    from pypaimon.table.source.split import DataSplit
    from pypaimon.table.source.deletion_file import DeletionFile

    table, deletions = vector_table_with_deletions
    table = table.copy({"vector-index.search-mode": "full"})
    indexed, = table.new_read_builder().new_scan().plan().splits()
    # One deletion in each of 100 Roaring containers still fits in 1 KiB on disk.
    vector = BitmapDeletionVector()
    for i in range(100):
        vector.delete(i * 65536 + 1)
    path = tmp_path / "sparse.dv"
    data = vector.serialize()
    path.write_bytes(data)
    sparse = DeletionFile(str(path), 0, int.from_bytes(data[:4], "big"), 100)
    assert sparse.length < 1024
    # Use the golden file for just the first four positions of the simulated large file.
    file = replace(indexed.files[0], row_count=100 * 65536)
    raw = DataSplit([file], indexed.partition, 1, True, [sparse])
    splits = [IndexedSplit(raw, [Range(0, 3)]), indexed]
    builder = _filtered_vector_builder(table, 2, batch=False)
    monkeypatch.setattr(primary_key_vector_scan, "_DV_CACHE_BYTES", budget)
    with patch.object(FileScanner, "scan", return_value=Plan(splits)):
        plan = builder.new_vector_search_scan().scan()
    assert plan.splits()[0].row_ranges_by_file[file.file_name] == (Range(2, 3),)
    # Skipping an oversized bitmap must leave room for the next small one.
    assert deletions[0] in plan.preloaded
    assert (sparse in plan.preloaded) == cache_sparse


@pytest.mark.parametrize("change", ["unfiltered", "transport", "plan_snapshot", "split_snapshot", "offset", "count"])
def test_primary_key_vector_index_checks_external_ranges(vector_table_with_deletions, change):
    import pickle
    from unittest.mock import patch
    from pypaimon.execution.python.deletionvectors.deletion_vector import DeletionVector

    _require_native("paimon_vindex")
    table, deletions = vector_table_with_deletions
    builder = (table.new_vector_search_builder().with_vector_column("embedding")
               .with_query_vector([1., 0., 0., 0.]).with_limit(4))
    if change != "unfiltered":
        builder.with_filter(table.new_read_builder().new_predicate_builder().greater_or_equal("id", 1))
    plan = builder.new_vector_search_scan().scan()
    if change == "transport":
        plan = pickle.loads(pickle.dumps(plan))
    split, = plan.splits()
    data = split.data_split
    split.row_ranges_by_file[data.files[0].file_name] = (Range(0, 3),)
    if change == "plan_snapshot":
        plan.snapshot_id += 1
    elif change == "split_snapshot":
        data.snapshot_id += 1
    elif change == "offset":
        data.data_deletion_files[0].offset = deletions[1].offset
    elif change == "count":
        data.data_deletion_files[0].cardinality = None
    with patch.object(DeletionVector, "read", wraps=DeletionVector.read) as read:
        result = builder.new_vector_search_read().read_plan(plan)
        read.assert_called_once_with(table.file_io, data.data_deletion_files[0])
    assert [p.row_position for p in result.positions] == ([1, 3] if change == "offset" else [0, 2])


def test_primary_key_vector_index_reuses_only_matching_sources(vector_table_with_deletions):
    from dataclasses import replace
    from unittest.mock import patch
    from pypaimon.execution.python.deletionvectors.deletion_vector import DeletionVector
    from pypaimon.execution.python.read.search.primary_key_index_read import _indexed_payloads
    from pypaimon.execution.python.index.pk.primary_key_index_source_file import PrimaryKeyIndexSourceFile
    from pypaimon.execution.python.index.pk.primary_key_index_source_meta import PrimaryKeyIndexSourceMeta

    table, deletions = vector_table_with_deletions
    predicate = table.new_read_builder().new_predicate_builder().greater_or_equal("id", 1)
    plan = (table.new_vector_search_builder().with_vector_column("embedding")
            .with_filter(predicate).new_vector_search_scan().scan())
    split, = plan.splits()
    # Add a second source to the same index and widen the pre-filtered ranges.
    # Only the first source has already loaded its DV.
    data = split.data_split
    first, = data.files
    second = replace(first, file_name="second.parquet")
    data.files.append(second)
    data.data_deletion_files.append(deletions[1])
    split.row_ranges_by_file[first.file_name] = (Range(0, 3),)
    payload, = split.payloads
    sources = [PrimaryKeyIndexSourceFile(f.file_name, f.row_count) for f in data.files]
    payload.row_count = data.row_count
    payload.global_index_meta.row_range_end = data.row_count - 1
    payload.global_index_meta.source_meta = PrimaryKeyIndexSourceMeta(first.level, sources).serialize()
    with patch.object(DeletionVector, "read", wraps=DeletionVector.read) as read:
        (_, _, include), = _indexed_payloads(table, split, plan.preloaded)
        read.assert_called_once_with(table.file_io, deletions[1])
    assert list(include) == [0, 2, 5, 7]


def test_primary_key_vector_integer_pre_filter(python_catalog):
    from unittest.mock import patch
    from pypaimon.execution.python.read.search import primary_key_vector_scan as scan

    _require_native("paimon_vindex")
    table = python_catalog.get_table("default.test_pk_vector_golden")
    predicates = table.new_read_builder().new_predicate_builder()
    queries = [[1., 0., 0., 0.], [0., 1., 0., 0.]]

    def search(predicate):
        single = table.new_vector_search_builder().with_query_vector(queries[0])
        batch = table.new_batch_vector_search_builder().with_query_vectors(queries)
        for builder in (single, batch):
            builder.with_vector_column("embedding").with_filter(predicate).with_limit(2)
        return [single.execute_local(), *batch.execute_batch_local()]

    # The equivalent IN predicate exercises the existing row evaluator.
    expected = search(predicates.is_in("id", [2, 3]))
    predicate = predicates.and_predicates([
        predicates.greater_than("id", 1), predicates.less_or_equal("id", 3)])
    with patch.object(scan, "GenericRow", wraps=scan.GenericRow) as row:
        actual = search(predicate)
    row.assert_not_called()
    assert len(actual) == len(expected) == 3
    for result, reference in zip(actual, expected):
        assert result.positions == reference.positions
        assert sorted(_read_search_result(table, result).column("id").to_pylist()) == [2, 3]


@pytest.mark.parametrize("file_format,tenant_column", [
    ("parquet", "tenant"),
    # Arrow Dataset also uses this name for a virtual column.
    ("avro", "__batch_index"),
])
def test_primary_key_vector_nullable_pre_filter(python_catalog, file_format, tenant_column):
    from contextlib import closing
    from unittest.mock import patch

    import pyarrow as pa

    from pypaimon import Schema
    from pypaimon.execution.python.read.search import primary_key_vector_scan as scan

    rows = pa.table({
        "id": pa.array(range(6), pa.int32()),
        tenant_column: pa.array([None, 7, 7, 9, None, 7], pa.int32()),
        "label": ["a", "a", "b", "b", "b", "a"],
    })
    name = "default.nullable_vector_filter_" + file_format
    python_catalog.create_table(name, Schema.from_pyarrow_schema(
        rows.schema, primary_keys=["id"], options={"bucket": "1", "file.format": file_format}), False)
    table = python_catalog.get_table(name)
    write = table.new_batch_write_builder()
    with closing(write.new_write()) as writer, closing(write.new_commit()) as commit:
        writer.write_arrow(rows)
        commit.commit(writer.prepare_commit())

    table = table.copy({"read.batch-size": "2"})
    builder = table.new_read_builder()
    split, = builder.new_scan().plan().splits()
    file, = split.files
    predicates = builder.new_predicate_builder()

    def ranges(predicate):
        return scan._residual_row_ranges(table, predicate, split, {})[file.file_name]

    tenant = predicates.equal(tenant_column, 7)
    with patch.object(scan, "GenericRow", wraps=scan.GenericRow) as row:
        # Evaluate the three batches of this file together.
        with patch.object(scan, "_residual_matches", wraps=scan._residual_matches) as matches:
            assert ranges(tenant) == (Range(1, 2), Range(5, 5))
        matches.assert_called_once()
        assert ranges(predicates.between(tenant_column, 7, 9)) == (Range(1, 3), Range(5, 5))
        assert ranges(predicates.equal(tenant_column, 8)) == ()
        combined = predicates.and_predicates([tenant, predicates.greater_or_equal("id", 2)])
        assert ranges(combined) == (Range(2, 2), Range(5, 5))
        assert ranges(predicates.less_than(tenant_column, 2 ** 63 - 1)) == (Range(1, 3), Range(5, 5))
        row.assert_not_called()
        assert ranges(predicates.less_than(tenant_column, 2 ** 63)) == (Range(1, 3), Range(5, 5))
        assert row.call_count == rows.num_rows
        row.reset_mock()
        mixed = predicates.and_predicates([tenant, predicates.equal("label", "a")])
        assert ranges(mixed) == (Range(1, 1), Range(5, 5))
        assert row.call_count == rows.num_rows


@pytest.mark.parametrize("ranges,positions", [
    ([(2, 2)], [2]),
    ([(1, 3)], [1, 2, 3]),
    ([(0, 0), (2, 2)], [0, 2]),
])
def test_primary_key_vector_refinement_pushes_parquet_ranges(python_catalog, tmp_path, ranges, positions):
    from dataclasses import replace
    from unittest.mock import patch
    import pyarrow.parquet as pq
    from pypaimon.execution.python.read import split_read
    from pypaimon.table.source.split import DataSplit
    from pypaimon.execution.python.read.search.search_types import PrimaryKeyVectorScanPlan

    _require_native("paimon_vindex")
    table = python_catalog.get_table("default.test_pk_vector_golden").copy({
        "read.batch-size": "1", "parquet.filter.columnindex.enabled": "true"})
    search = (table.new_vector_search_builder().with_vector_column("embedding")
              .with_query_vector([1., 0., 0., 0.]).with_limit(4).with_option("ivf.refine_factor", "2"))
    plan = search.new_vector_search_scan().scan()
    split, = plan.splits()
    source = split.data_split
    file, = source.files
    # Keep the indexed rows in order, but split the file into two row groups without page indexes.
    path = tmp_path / file.file_name
    pq.write_table(pq.read_table(file.physical_path()), path, row_group_size=2)
    file = replace(file, file_path=str(path), file_size=path.stat().st_size)
    selected = replace(split, data_split=DataSplit([file], source.partition, source.bucket),
                       row_ranges_by_file={file.file_name: tuple(Range(*r) for r in ranges)})
    plan = PrimaryKeyVectorScanPlan(plan.snapshot_id, [selected], plan.snapshot())
    with patch.object(split_read, "FormatPyArrowReader", wraps=split_read.FormatPyArrowReader) as read:
        result = search.new_vector_search_read().read_plan(plan)
    assert [p.row_position for p in result.positions] == positions
    scores = [1., 0.9, 0., 0.]
    assert [p.score for p in result.positions] == pytest.approx([scores[i] for i in positions])
    read.assert_called_once()
    assert read.call_args.kwargs["row_ranges"] == ranges

    # The final single-file lookup can push down the same physical positions as refinement.
    with patch.object(split_read, "FormatPyArrowReader", wraps=split_read.FormatPyArrowReader) as lookup:
        assert _read_search_result(table, result).column("id").to_pylist() == [i + 1 for i in positions]
    lookup.assert_called_once()
    assert lookup.call_args.kwargs["row_ranges"] == ranges


def test_java_primary_key_vector_refinement_uses_persisted_metric(python_catalog):
    _require_native("paimon_vindex")
    table = python_catalog.get_table("default.test_pk_vector_golden")

    def search(read_table):
        return (read_table.new_vector_search_builder()
                .with_vector_column("embedding")
                .with_query_vector([1.0, 0.0, 0.0, 0.0])
                .with_limit(3)
                .with_option("ivf.refine_factor", "2")
                .execute_local())

    expected = search(table).positions
    assert expected
    for metric in ("l2", "inner_product", "cosine"):
        changed = table.copy({"fields.embedding.distance.metric": metric})
        assert search(changed).positions == expected


def test_java_primary_key_full_text_index(catalog):
    _require_native("paimon_ftindex")
    table = catalog.get_table("default.test_pk_full_text_golden")
    query = json.dumps({"match": {"query": "Paimon"}}, separators=(",", ":"))
    result = (table.new_full_text_search_builder()
              .with_query("content", query)
              .with_limit(10)
              .execute_local())
    rows = _read_search_result(table, result)
    assert sorted(rows.column("id").to_pylist()) == [1, 3]


@pytest.mark.parametrize("metric,expected_id", [("l2", 2), ("cosine", 1), ("inner_product", 1)])
def test_java_primary_key_raw_only_uses_column_metric(catalog, metric, expected_id):
    table = catalog.get_table("default.test_pk_vector_golden")
    # Remove legacy aliases so only the documented PK column option is available.
    options = {key: None for key in table.options.to_map() if key.endswith(".metric")}
    options.update({"fields.embedding.pk-vector.distance.metric": metric,
                    "fields.other.pk-vector.distance.metric": "cosine",
                    "vector-index.search-mode": "full"})
    table = table.copy(options)
    query = [0.1, 0.0, 0.0, 0.0]
    builder = (table.new_vector_search_builder().with_vector_column("embedding")
               .with_query_vector(query).with_limit(1))
    plan = builder.new_vector_search_scan().scan()
    if is_rust_table(table):
        from pypaimon_rust import PrimaryKeyVectorSearchSplit, VectorScanPlan
        splits = [PrimaryKeyVectorSearchSplit(
            split.data_split(), [], [f.file_name for f in split.data_split().data_files()],
            split.row_ranges_by_file()) for split in plan.splits()]
        raw_plan = VectorScanPlan(splits, plan.snapshot())
    else:
        raw_plan = _raw_plan(plan)
    result = builder.new_vector_search_read().read_plan(raw_plan)
    rows = _read_search_result(table, result)
    assert rows.column("id").to_pylist() == [expected_id]
    expected_score = _compute_score(_PreparedQuery(query, metric), rows.column("embedding")[0].as_py())
    # The Rust reader returns a single-precision score.
    score = result.positions()[0][4] if is_rust_table(table) else result.positions[0].score
    assert score == pytest.approx(expected_score)


def test_java_primary_key_vector_refinement_matches_scalar(python_catalog):
    from unittest import mock
    from pypaimon.execution.python.read.search import vector_search_read as scoring

    _require_native("paimon_vindex")
    table = python_catalog.get_table("default.test_pk_vector_golden")

    def search():
        return (table.new_vector_search_builder()
                .with_vector_column("embedding")
                .with_query_vector([1.0, 0.0, 0.0, 0.0])
                .with_option("ivf.refine_factor", "2")
                .with_limit(2).execute_local())

    with mock.patch.object(scoring, "_compute_scores", lambda *args: None):
        expected = search()
    with mock.patch.object(scoring, "_compute_scores", wraps=scoring._compute_scores) as fast:
        actual = search()
    assert actual.positions == expected.positions
    assert actual.positions
    assert fast.call_count > 0


def _raw_plan(plan):
    from dataclasses import replace
    from pypaimon.execution.python.read.search.search_types import PrimaryKeyVectorScanPlan
    return PrimaryKeyVectorScanPlan(plan.snapshot_id, [
        replace(split, payloads=(), uncovered_data_files=tuple(
            file.file_name for file in split_files(split.data_split))) for split in plan.splits()])


def test_java_primary_key_raw_vectors_match_scalar(python_catalog):
    from unittest import mock
    from pypaimon.execution.python.read.search import vector_search_read as scoring

    table = python_catalog.get_table("default.test_pk_vector_golden")
    builder = (table.new_vector_search_builder()
               .with_vector_column("embedding")
               .with_query_vector([1.0, 0.0, 0.0, 0.0]).with_limit(2))
    plan = builder.new_vector_search_scan().scan()
    raw_plan = _raw_plan(plan)
    reader = builder.new_vector_search_read()
    with mock.patch.object(scoring, "_compute_scores", lambda *args: None):
        expected = list(reader._raw_candidates(raw_plan))
    with mock.patch.object(scoring, "_compute_scores", wraps=scoring._compute_scores) as fast:
        actual = list(reader._raw_candidates(raw_plan))
    assert actual == expected
    assert actual
    assert fast.call_count > 0


@pytest.mark.execution_defaults
@pytest.mark.parametrize("native", [False, True])
@pytest.mark.parametrize("kind", ["vector", "batch", "text"])
def test_search_splits_keep_captured_snapshot_after_append(tmp_path, kind, native):
    from contextlib import closing
    import pickle
    import pyarrow as pa

    catalog = _golden_catalog(tmp_path, **{"native.enabled": native})
    if kind == "text":
        from pypaimon.tests.vector_search_filter_test import match_query
        table = catalog.get_table("default.test_pk_full_text_golden")
        query = table.new_full_text_search_builder().with_query("content", match_query("Paimon")).with_limit(2)
        scan = query.new_full_text_scan()
        reader = query.new_full_text_read()
    else:
        table = catalog.get_table("default.test_pk_vector_golden").copy({
            "ivf-flat.metric": "inner_product", "vector-index.search-mode": "full"})
        vector = [1., 0., 0., 0.]
        if kind == "batch":
            query = (table.new_batch_vector_search_builder().with_vector_column("embedding")
                     .with_query_vectors([vector, vector]).with_limit(2))
            reader = query.new_batch_vector_search_read()
        else:
            query = (table.new_vector_search_builder().with_vector_column("embedding")
                     .with_query_vector(vector).with_limit(2))
            reader = query.new_vector_search_read()
        scan = query.new_vector_search_scan()
    plan = scan.scan()
    splits = pickle.loads(pickle.dumps(plan.splits()))
    assert splits
    if kind == "text":
        write = table.new_batch_write_builder()
        with closing(write.new_write()) as writer, closing(write.new_commit()) as commit:
            writer.write_arrow(pa.table({"id": pa.array([9], pa.int32()), "content": ["Paimon"]}))
            commit.commit(writer.prepare_commit())
    else:
        _append_unindexed_vector(table)
    snapshot_id = plan.snapshot().id if native else plan.snapshot_id
    assert table.latest_snapshot().id > snapshot_id

    def results(items):
        return reader.read_batch(items) if kind == "batch" else [reader.read(items)]

    def selection(result):
        if native:
            return result.snapshot_id(), result.positions()
        return result.snapshot_id, result.positions

    expected = reader.read_batch_plan(plan) if kind == "batch" else [reader.read_plan(plan)]
    expected = [selection(result) for result in expected]
    assert all(sid == snapshot_id and positions for sid, positions in expected)
    empty_id = None if native else 0
    assert all(sid == empty_id and not positions for sid, positions in map(selection, results([])))
    if kind != "text":
        with pytest.raises(ValueError, match="captured plan"):
            results(splits)
        return
    assert [selection(result) for result in results(splits)] == expected
    with pytest.raises(ValueError, match="share a captured snapshot"):
        results(splits + scan.scan().splits())
