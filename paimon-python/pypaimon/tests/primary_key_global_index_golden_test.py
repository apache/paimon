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

from pypaimon.execution.python.read.search.vector_scoring import _PreparedQuery, _compute_score
from pypaimon.catalog.catalog_factory import CatalogFactory


GOLDEN_ARCHIVE = os.path.join(
    os.path.dirname(__file__), "resources", "pk_global_index_golden.tar.gz")


@pytest.fixture(scope="module")
def catalog(tmp_path_factory):
    warehouse = tmp_path_factory.mktemp("pk_global_index_golden")
    with tarfile.open(GOLDEN_ARCHIVE, "r:gz") as archive:
        if sys.version_info >= (3, 12):
            archive.extractall(warehouse, filter="data")
        else:
            archive.extractall(warehouse)
    return CatalogFactory.create({"warehouse": str(warehouse)})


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


def test_java_primary_key_vector_index(catalog):
    _require_native("paimon_vindex")
    table = catalog.get_table("default.test_pk_vector_golden")
    result = (table.new_vector_search_builder()
              .with_vector_column("embedding")
              .with_query_vector([1.0, 0.0, 0.0, 0.0])
              .with_limit(2)
              .execute_local())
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


@pytest.mark.native_plan
@pytest.mark.parametrize("selected", [None, 3, 999])
def test_native_primary_key_batch_preserves_positions_and_query_order(catalog, monkeypatch, selected):
    from pypaimon.table.source import search_dispatch

    def forbid(*args, **kwargs):
        pytest.fail("Primary-key batch search fell back to Python")

    monkeypatch.setattr(search_dispatch, "_python_vector_scan", forbid)
    monkeypatch.setattr(search_dispatch, "_python_vector_read", forbid)
    table = catalog.get_table("default.test_pk_vector_golden").copy({"read.native.enabled": "true"})
    queries = [[1., 0., 0., 0.], [0., 1., 0., 0.], [1., 0., 0., 0.]]

    def configure(builder):
        if selected is not None:
            builder.with_filter(table.new_read_builder().new_predicate_builder().equal("id", selected))
        return builder.with_vector_column("embedding").with_limit(2)

    expected = [configure(table.new_vector_search_builder()).with_query_vector(query).execute_local()
                for query in queries]
    batch = configure(table.new_batch_vector_search_builder()).with_query_vectors(queries)
    plan = batch.new_vector_search_scan().scan()
    reader = batch.new_batch_vector_search_read()
    for results in (batch.execute_batch_local(), reader.read_batch_plan(pickle.loads(pickle.dumps(plan)))):
        assert len(results) == len(queries)
        for actual, reference in zip(results, expected):
            assert actual.snapshot_id == reference.snapshot_id == plan.snapshot_id
            assert actual.positions == reference.positions
            assert _read_search_result(table, actual).equals(_read_search_result(table, reference))
            if selected == 999:
                assert not actual.positions


@pytest.mark.parametrize("metric,scores", [
    ("l2", [1.0, 1 / 1.02, 1 / 3]),
    ("inner_product", [1.0, 0.9, 0.0]),
    ("cosine", [1.0, 0.9 / (0.82 ** 0.5), 0.0]),
])
def test_java_primary_key_vector_refinement_uses_table_metric(catalog, metric, scores):
    _require_native("paimon_vindex")
    table = catalog.get_table("default.test_pk_vector_golden").copy({
        "fields.embedding.distance.metric": metric})
    result = (table.new_vector_search_builder()
              .with_vector_column("embedding")
              .with_query_vector([1.0, 0.0, 0.0, 0.0])
              .with_limit(3)
              .with_option("ivf.refine_factor", "2")
              .execute_local())
    assert [p.row_position for p in result.positions] == [0, 1, 2]
    assert [p.score for p in result.positions] == pytest.approx(scores)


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
    from dataclasses import replace
    from pypaimon.table.source.search_types import PrimaryKeyVectorScanPlan

    table = catalog.get_table("default.test_pk_vector_golden")
    # Remove legacy aliases so only the documented PK column option is available.
    options = {key: None for key in table.options.options.to_map() if key.endswith(".metric")}
    options.update({"fields.embedding.pk-vector.distance.metric": metric,
                    "fields.other.pk-vector.distance.metric": "cosine",
                    "vector-index.search-mode": "full"})
    table = table.copy(options)
    query = [0.1, 0.0, 0.0, 0.0]
    builder = (table.new_vector_search_builder().with_vector_column("embedding")
               .with_query_vector(query).with_limit(1))
    plan = builder.new_vector_search_scan().scan()
    raw_plan = PrimaryKeyVectorScanPlan(plan.snapshot_id, [
        replace(split, payloads=(), uncovered_data_files=tuple(
            file.file_name for file in split.data_split.files)) for split in plan.splits()])
    result = builder.new_vector_search_read().read_plan(raw_plan)
    rows = _read_search_result(table, result)
    assert rows.column("id").to_pylist() == [expected_id]
    assert result.positions[0].score == pytest.approx(_compute_score(
        _PreparedQuery(query, metric), rows.column("embedding")[0].as_py()))


@pytest.mark.python_read
def test_java_primary_key_vector_refinement_matches_scalar(catalog):
    from unittest import mock
    from pypaimon.execution.python.read.search import vector_search_read as scoring

    _require_native("paimon_vindex")
    table = catalog.get_table("default.test_pk_vector_golden")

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


@pytest.mark.python_read
def test_java_primary_key_raw_vectors_match_scalar(catalog):
    from dataclasses import replace
    from unittest import mock
    from pypaimon.execution.python.read.search import vector_search_read as scoring
    from pypaimon.table.source.search_types import PrimaryKeyVectorScanPlan

    table = catalog.get_table("default.test_pk_vector_golden")
    builder = (table.new_vector_search_builder()
               .with_vector_column("embedding")
               .with_query_vector([1.0, 0.0, 0.0, 0.0]).with_limit(2))
    plan = builder.new_vector_search_scan().scan()
    raw_plan = PrimaryKeyVectorScanPlan(plan.snapshot_id, [
        replace(split, payloads=(), uncovered_data_files=tuple(
            file.file_name for file in split.data_split.files)) for split in plan.splits()])
    reader = builder.new_vector_search_read()
    with mock.patch.object(scoring, "_compute_scores", lambda *args: None):
        expected = list(reader._raw_candidates(raw_plan))
    with mock.patch.object(scoring, "_compute_scores", wraps=scoring._compute_scores) as fast:
        actual = list(reader._raw_candidates(raw_plan))
    assert actual == expected
    assert actual
    assert fast.call_count > 0
