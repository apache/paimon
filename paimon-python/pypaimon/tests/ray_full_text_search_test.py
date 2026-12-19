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

from unittest.mock import patch

import pytest

pytest.importorskip("ray")

from pypaimon.ray.search_execution import RaySearchTaskExecutor
from pypaimon.tests.search_execution_test_helpers import task_parts
pytest.importorskip("paimon_ftindex")

import pypaimon.multimodal as pm
from pypaimon.tests import ray_vector_search_test as ray_fixtures
from pypaimon.tests import full_text_scalar_filter_test as text_fixtures
from pypaimon.execution.native.read import search_execution
from pypaimon.execution.python.read.search import distributed_full_text_search as module

ray_cluster = ray_fixtures.ray_cluster
docs = text_fixtures.docs


@pytest.mark.parametrize("predicate", [None, "label = 'target'", "pt = 'b'", "id < 0"])
@pytest.mark.parametrize("concurrency", [1, 2])
def test_index_raw_filters_and_scores(docs, ray_cluster, predicate, concurrency):
    text_fixtures.append_rows(docs)
    docs.delete("id = 1")
    query = docs.search("paimon", column="text", pre_filter=predicate).select(["id"]).with_score().order_by_score()
    expected = query.to_list()
    dispatched = []
    original = RaySearchTaskExecutor.map

    def record(executor, tasks, ordered=False):
        worker, context, items = task_parts(tasks)
        dispatched.append((worker.__name__, len(items)))
        return original(executor, tasks, ordered=ordered)

    with patch.object(RaySearchTaskExecutor, "map", record):
        assert query.to_list(execution="ray", concurrency=concurrency) == expected
    if predicate is None:
        if docs.raw_table.options.native_read_enabled():
            # Rust plans separate indexed and unindexed tasks with one worker.
            assert dispatched == [("_execute_task", 1), ("_execute_task", 1)]
        else:
            assert ("_search_index", 1) in dispatched
            assert ("_search_raw", 1) in dispatched


@pytest.mark.parametrize("ranker", ["rrf", "weighted_score", "mrr"])
def test_hybrid_routes_preserve_ranking(docs, ray_cluster, ranker):
    text_fixtures.append_rows(docs)
    query = docs.search_hybrid([
        pm.vector_route("embedding", [0., 1.], limit=3, weight=2),
        pm.text_route("paimon", column="text", limit=4),
    ], ranker=ranker, pre_filter="id > 0").select(["id"]).with_score().order_by_score().limit(3)
    assert query.to_list(execution="ray", concurrency=2) == query.to_list()


def test_snapshot_pinning_and_post_filter(docs, ray_cluster):
    saved = docs.raw_table.snapshot_manager().get_latest_snapshot().id
    docs.delete("id = 2")
    query = docs.search("paimon", column="text", snapshot_id=saved,
                        pre_filter="label = 'target'").select(["id"]).with_score()
    assert query.to_list(execution="ray") == query.to_list()
    query.where("id = -1")
    assert query.to_list(execution="ray") == []


@pytest.mark.parametrize("options", [{"execution": "unknown"}, {"concurrency": 2},
                                     {"execution": "ray", "concurrency": 0},
                                     {"execution": "ray", "ray_remote_args": {"num_returns": 2}}])
def test_execution_validation(docs, options):
    with pytest.raises(ValueError):
        docs.search("paimon", column="text").to_arrow(**options)


def test_multiple_index_shards_and_worker_failure(docs, ray_cluster):
    text_fixtures.append_rows(docs)
    docs.raw_table.copy({"deletion-vectors.enabled": "false"}).create_global_index("text", "full-text")
    query = docs.search("paimon", column="text").select(["id"]).with_score().order_by_score()
    assert query.to_list(execution="ray", concurrency=2) == query.to_list()
    target = ((search_execution, "_execute_task") if docs.raw_table.options.native_read_enabled()
              else (module, "_search_index"))
    with patch.object(*target, _fail_index):
        with pytest.raises(Exception, match="injected full-text failure"):
            query.to_arrow(execution="ray", concurrency=1)
    assert query.to_list(execution="ray") == query.to_list()


def _fail_index(reader, item, scalar_filter=None):
    raise RuntimeError("injected full-text failure")


@pytest.mark.parametrize("scalar_index", [None, "btree", "bitmap"])
def test_prefilter_and_deletion_vector_reads_stay_off_driver(docs, ray_cluster, scalar_index):
    from pypaimon.execution.python.read.search.full_text_read import DataEvolutionFullTextRead
    from pypaimon.execution.python.read.search import global_index_live_row_filter

    if scalar_index:
        docs.raw_table.copy({"deletion-vectors.enabled": "false"}).create_global_index("label", scalar_index)
    text_fixtures.append_rows(docs)
    docs.delete("id = 1")
    query = docs.search("paimon", column="text", pre_filter="label LIKE '%target%'").select(
        ["id"]).with_score().order_by_score()
    expected = query.to_list()
    # Workers load their own module globals; these guards apply to the driver.
    with patch.object(DataEvolutionFullTextRead, "_matched_indexed_rows",
                      side_effect=AssertionError("driver scalar evaluation")), \
            patch.object(DataEvolutionFullTextRead, "_matching_rows",
                         side_effect=AssertionError("driver candidate data read")), \
            patch.object(global_index_live_row_filter, "live_rows",
                         side_effect=AssertionError("driver deletion-vector read")):
        assert query.to_list(execution="ray", concurrency=2) == expected


@pytest.mark.python_read
def test_shared_scalar_indexes_are_evaluated_once(tmp_path, ray_cluster):
    import pyarrow as pa

    docs = pm.connect(options={"warehouse": str(tmp_path / "warehouse")}).create_table(
        "docs", schema=pa.schema([("id", pa.int64()), ("text", pa.string()), ("label", pa.string())]),
        options={"file.format": "parquet", "write.native.enabled": "false", "commit.native.enabled": "false",
                 "full-text-index.search-mode": "full"})
    docs.add([{"id": i, "text": "paimon " * (i + 1), "label": "keep" if i % 2 else "drop"}
              for i in range(6)])
    table = docs.raw_table.copy({"deletion-vectors.enabled": "false"})
    table.create_global_index("label", "btree")
    table.create_global_index("text", "full-text", options={"global-index.row-count-per-shard": "2"})
    query = docs.search("paimon", column="text", pre_filter="label = 'keep'").select(
        ["id"]).with_score().order_by_score()
    expected = query.to_list()
    calls_path = str(tmp_path / "filter-calls")
    original = module._prepare_scalar_filter

    def record(reader, split):
        with open(calls_path, "a") as calls:
            calls.write("filter\n")
        return original(reader, split)

    with patch.object(module, "_prepare_scalar_filter", record):
        assert query.to_list(execution="ray", concurrency=2) == expected
    with open(calls_path) as calls:
        assert calls.read().splitlines() == ["filter"]


def test_worker_filters_use_planned_snapshot(docs, ray_cluster):
    query = docs.search("paimon", column="text", pre_filter="id >= 0").select(["id"]).order_by_score()
    expected = query.to_list()
    original = RaySearchTaskExecutor.map
    committed = []

    def commit_before_dispatch(executor, tasks, ordered=False):
        if not committed:
            docs.delete("id = 0")
            committed.append(True)
        return original(executor, tasks, ordered=ordered)

    with patch.object(RaySearchTaskExecutor, "map", commit_before_dispatch):
        assert query.to_list(execution="ray", concurrency=2) == expected
    assert committed == [True]
    assert query.to_list(execution="ray") == query.to_list()
    assert query.to_list() != expected
