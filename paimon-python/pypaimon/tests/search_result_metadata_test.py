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

import pickle
from unittest.mock import patch

import pyarrow as pa
import pytest

import pypaimon.multimodal as pm
from pypaimon.table.table_factory import is_rust_table
from pypaimon.multimodal.query import ScanQuery


@pytest.fixture
def docs(tmp_path):
    schema = pa.schema([("id", pa.int64()), ("text", pa.string()),
                        ("embedding", pa.list_(pa.float32(), 2))])
    table = pm.connect(options={"warehouse": str(tmp_path)}).create_table(
        "docs", schema=schema, options={"file.format": "parquet", "vector.file.format": "parquet",
                                        "vector-index.search-mode": "full", "read.batch-size": "1",
                                        "deletion-vectors.enabled": "true"})
    table.add(pa.table({"id": [0, 1, 2, 3], "text": ["paimon long document", "paimon", "other", "paimon"],
                        "embedding": [[2., 1.], [0., 1.], [1., 1.], [0., 1.]]}, schema=schema))
    return table


def query(docs, batch=False, **kwargs):
    return (docs.search_vectors([[0., 1.], [2., 1.]], **kwargs) if batch else
            docs.search([0., 1.], **kwargs)).limit(4)


@pytest.mark.parametrize("batch", [False, True])
@pytest.mark.parametrize("indexed", [False, True])
def test_scores_align_with_rows_and_ordering_is_opt_in(docs, batch, indexed):
    if indexed:
        pytest.importorskip("paimon_vindex")
        docs.raw_table.copy({"deletion-vectors.enabled": "false"}).create_global_index(
            "embedding", "ivf-flat", options={"ivf-flat.nlist": "1", "ivf-flat.distance.metric": "l2"})
    plain = query(docs, batch).select(["id"]).to_arrow()
    scored = query(docs, batch).select(["id"]).with_score().to_arrow()
    ordered = query(docs, batch).select(["id"]).with_score("relevance").order_by_score().to_arrow()
    plain, scored, ordered = ([plain], [scored], [ordered]) if not batch else (plain, scored, ordered)
    expected = [[.2, 1., .5, 1.], [1., .2, .5, .2]]
    for i, (before, after, ranked) in enumerate(zip(plain, scored, ordered)):
        assert before.equals(after.select(["id"]))
        assert after.column("_score").type == pa.float64()
        expected_scores = [expected[i][row] for row in after["id"].to_pylist()]
        assert after.column("_score").to_pylist() == pytest.approx(expected_scores)
        ids = ranked["id"].to_pylist()
        assert ids == sorted(range(4), key=lambda row: (-expected[i][row], row))
        assert ranked.column_names == ["id", "relevance"]


@pytest.mark.parametrize("batch", [False, True])
@pytest.mark.parametrize("projection", [[], ["_ROW_ID"]])
@pytest.mark.parametrize("indexed", [False, True])
def test_metadata_only_skips_final_lookup(docs, batch, projection, indexed):
    if indexed:
        pytest.importorskip("paimon_vindex")
        docs.raw_table.copy({"deletion-vectors.enabled": "false"}).create_global_index(
            "embedding", "ivf-flat", options={"ivf-flat.nlist": "1", "ivf-flat.distance.metric": "l2"})
    with patch.object(ScanQuery, "_read_global_index_result", side_effect=AssertionError("final lookup")):
        actual = query(docs, batch).select(projection).with_score().order_by_score().to_arrow()
    for result in actual if batch else [actual]:
        assert result.num_rows == 4
        assert result.column_names == projection + ["_score"]
        assert result["_score"].to_pylist() == sorted(result["_score"].to_pylist(), reverse=True)


def test_scored_result_transport_preserves_shifted_and_unselected_hits():
    from pypaimon.globalindex.vector_search_result import DictBasedScoredIndexResult, ScoredGlobalIndexResult

    source = DictBasedScoredIndexResult({1: 0.25, 3: 0.75})
    best = pickle.loads(pickle.dumps(source.top_k(1).offset(10)))
    assert list(best.results()) == [13]
    best.results().add(11)
    assert [best.score_getter()(row) for row in best.results()] == [0.25, 0.75]
    empty = pickle.loads(pickle.dumps(ScoredGlobalIndexResult.create_empty()))
    assert empty.is_empty() and empty.score_getter()(0) == 0.0


def test_offset_preserves_native_ranking_and_restored_scores():
    GlobalIndexResult = pytest.importorskip('pypaimon_rust').GlobalIndexResult
    from pypaimon.execution.native.read.native_search_plan import NativeScoredResult

    source = NativeScoredResult(GlobalIndexResult.from_scored_row_ids({1: 0.25, 3: 0.75, 4: 0.5}))
    best = source.top_k(2).offset(100).top_k(1).offset(10)
    assert set(vars(best)) == {'_native_result'}
    assert best._native_result.row_ids() == {113: 0.75}
    restored = pickle.loads(pickle.dumps(best))
    restored.results().add(111)
    assert restored.score_getter()(111) == 0.25
    assert list(restored.offset(2).results()) == [113, 115]
    assert set(vars(source)) == {'_native_result'}


def test_scored_bitmap_is_shared_and_accepts_user_bitmaps():
    from pypaimon.utils.roaring_bitmap import RoaringBitmap64
    from pypaimon.execution.native.read.native_search_plan import NativeScoredResult, to_native_scored_result

    sdk = pytest.importorskip("pypaimon_rust")
    native = sdk.GlobalIndexResult.from_scored_row_ids({1: .5, 2: .25, 3: .75})
    hits = NativeScoredResult(native)
    rows = hits.results()
    assert rows._data is native.results()
    assert to_native_scored_result(hits) is native
    user = RoaringBitmap64()
    user.add_range(2, 3)
    assert rows.intersection_cardinality(user) == user.intersection_cardinality(rows) == 2
    assert RoaringBitmap64.and_(rows, user) == user
    assert RoaringBitmap64.or_(user, rows) == rows
    assert RoaringBitmap64.remove_all(rows, user).to_list() == [1]
    rows.remove_all_inplace(user)
    assert native.row_ids() == {1: .5}
    rows.or_inplace(user)
    assert rows.range_cardinality(2, 3) == 2
    assert RoaringBitmap64.deserialize(rows.serialize()) == rows
    restored, alias = pickle.loads(pickle.dumps((hits, rows)))
    alias.clear()
    alias.add_range(2, 3)
    assert restored.results() == user
    assert restored._native_result.row_ids() == {2: .25, 3: .75}
    assert native.row_ids() == {1: .5, 2: .25, 3: .75}


def test_inspecting_bitmap_does_not_shift_discarded_hits():
    GlobalIndexResult = pytest.importorskip('pypaimon_rust').GlobalIndexResult
    from pypaimon.execution.native.read.native_search_plan import NativeScoredResult, to_native_scored_result

    hits = NativeScoredResult(GlobalIndexResult.from_scored_row_ids({1: 1.0, (1 << 63) - 1: 0.25}))
    best = hits.top_k(1).offset(1)
    assert list(best.results()) == [2]
    assert to_native_scored_result(best).row_ids() == {2: 1.0}
    shifted = pickle.loads(pickle.dumps(best.offset(-1)))
    assert isinstance(shifted, NativeScoredResult)
    assert list(shifted.results()) == [1]
    assert shifted.score_getter()(1) == 1.0
    shifted = NativeScoredResult(GlobalIndexResult.from_scored_row_ids({0: .25, 1: 1.})).top_k(1).offset(-1)
    assert shifted.score_getter()(0) == 1.0
    assert shifted.score_getter()(-1) is None


def test_top_k_keeps_live_scores_and_respects_edited_selection(docs):
    single = query(docs).select(["id"]).with_score().order_by_score()._for_execution()
    hits = single._execute_vector(single)
    assert not hits.is_empty()
    assert hits.top_k(4) is hits
    assert hits.top_k(0).is_empty()
    with pytest.raises(ValueError, match="non-negative"):
        hits.top_k(-1)
    best = hits.top_k(2)
    if is_rust_table(single._table):
        assert best._native_result.snapshot_id() == hits._native_result.snapshot_id()
        assert "_bitmap" not in vars(hits) and "_bitmap" not in vars(best)
        assert "_id_to_scores" not in vars(hits)
    assert single._read_global_index_result(best)["id"].to_pylist() == [1, 3]
    hits.results().remove_all_inplace(best.results())
    assert single._read_global_index_result(hits.top_k(1))["id"].to_pylist() == [2]
    hits.results().clear()
    assert hits.is_empty()


@pytest.mark.parametrize("inspect_first", [False, True])
def test_top_k_can_restore_original_hits(docs, inspect_first):
    single = query(docs).select(["id"]).with_score().order_by_score()._for_execution()
    hits = single._execute_vector(single)
    if inspect_first:
        hits.results()
    best = hits.top_k(2).top_k(1)
    if is_rust_table(single._table) and not inspect_first:
        assert "_id_to_scores" not in vars(hits)
    best = pickle.loads(pickle.dumps(best))
    row_id = next(row["_ROW_ID"] for row in docs.scan().select(["id"]).with_row_id().to_list()
                  if row["id"] == 2)
    best.results().add(row_id)
    assert single._read_global_index_result(best).to_pylist() == [
        {"id": 1, "_score": 1.0}, {"id": 2, "_score": .5}]


@pytest.mark.parametrize("column", ["id", "_ROW_ID"])
def test_search_uses_current_hits_after_transport_and_bitmap_edits(docs, column, monkeypatch):
    from pypaimon.globalindex.vector_search_result import DictBasedScoredIndexResult
    from pypaimon.utils.roaring_bitmap import RoaringBitmap64

    ids = {row["id"]: row["_ROW_ID"] for row in docs.scan().select(["id"]).with_row_id().to_list()}
    single = query(docs).select([column]).with_score().order_by_score()._for_execution()
    batch = query(docs, batch=True).select([column]).with_score().order_by_score()._for_execution()
    live = single._execute_vector(single)
    encoded = pickle.dumps(live)
    transported = pickle.loads(encoded)
    edited = pickle.loads(encoded)
    removed = RoaringBitmap64()
    removed.add(ids[1])
    edited.results().remove_all_inplace(removed)
    supplied = DictBasedScoredIndexResult({ids[0]: .25, ids[1]: .75})

    if is_rust_table(single._table):
        assert "_id_to_scores" not in vars(transported)
        assert transported._native_result.snapshot_id() == live._native_result.snapshot_id()

        def unexpected(*args):
            raise AssertionError("Native lookup used Python for union or score ordering")

        monkeypatch.setattr(live, "results", unexpected)
        monkeypatch.setattr(transported, "results", unexpected)
        monkeypatch.setattr(RoaringBitmap64, "or_", unexpected)
        monkeypatch.setattr(RoaringBitmap64, "serialize", unexpected)
        monkeypatch.setattr(RoaringBitmap64, "deserialize", unexpected)
        monkeypatch.setattr("pypaimon.execution.python.read.search.result.vector_score_order", unexpected)

    def check(table, rows, scores):
        assert table[column].to_pylist() == [ids[i] if column == "_ROW_ID" else i for i in rows]
        assert table["_score"].to_pylist() == pytest.approx(scores)

    check(single._read_global_index_result(transported), [1, 3, 2, 0], [1., 1., .5, .2])
    check(single._read_global_index_result(edited), [3, 2, 0], [1., .5, .2])
    original, subset, external = batch._read_batch_results([live, edited, supplied])
    check(original, [1, 3, 2, 0], [1., 1., .5, .2])
    check(subset, [3, 2, 0], [1., .5, .2])
    check(external, [1, 0], [.75, .25])

    # The caller can keep editing the same bitmap after a completed lookup.
    removed.add(ids[3])
    edited.results().remove_all_inplace(removed)
    check(single._read_global_index_result(edited), [2, 0], [.5, .2])


def test_ordering_does_not_require_score_projection(docs):
    actual = query(docs).select(["id"]).order_by_score().to_list()
    assert actual == [{"id": 1}, {"id": 3}, {"id": 2}, {"id": 0}]


@pytest.mark.parametrize("batch", [False, True])
def test_score_only_with_post_filter(docs, batch):
    actual = query(docs, batch).select([]).where("id >= 2").with_score().order_by_score().to_arrow()
    for i, table in enumerate(actual if batch else [actual]):
        expected = [1., .5] if i == 0 else [.5, .2]
        assert table.column_names == ["_score"]
        assert table["_score"].to_pylist() == pytest.approx(expected)


@pytest.mark.parametrize("batch", [False, True])
@pytest.mark.parametrize("column", ["id", "_ROW_ID"])
def test_duplicate_projections_keep_scores(docs, batch, column):
    actual = query(docs, batch).select([column, column]).with_score().order_by_score().to_arrow()
    for table in actual if batch else [actual]:
        assert table.column_names == [column, column, "_score"]
        assert table.column(0).equals(table.column(1))
    if column == "_ROW_ID":
        with_lookup = query(docs, batch).select([column, column]).where("id >= 0").with_score().to_arrow()
        assert (with_lookup[0] if batch else with_lookup).schema == (actual[0] if batch else actual).schema


@pytest.mark.parametrize("batch", [False, True])
def test_post_filter_and_deleted_rows_keep_score_alignment(docs, batch):
    docs.delete("id = 1")
    actual = query(docs, batch).select(["id"]).where("id >= 2").with_score().order_by_score().to_arrow()
    tables = actual if batch else [actual]
    assert tables[0].to_pylist() == [{"id": 3, "_score": 1.}, {"id": 2, "_score": .5}]
    with patch.object(ScanQuery, "_read_global_index_result", wraps=None) as lookup:
        lookup.side_effect = RuntimeError("post filter needs lookup")
        with pytest.raises(RuntimeError, match="post filter needs lookup"):
            query(docs, batch).select(["_ROW_ID"]).where("id >= 2").with_score().to_arrow()


@pytest.mark.python_only
def test_query_authorization_keeps_final_lookup(docs):
    from pypaimon.execution.python.catalog.filesystem_catalog import FileSystemCatalog
    from pypaimon.catalog.table_query_auth import TableQueryAuthResult
    from pypaimon.globalindex.vector_search_result import DictBasedScoredIndexResult
    from pypaimon.tests.table_query_auth_test import _simple_filter_json

    docs.raw_table = docs.raw_table.copy({"query-auth.enabled": "true"})
    result = DictBasedScoredIndexResult({0: .2, 1: 1., 2: .5, 3: 1.})
    auth = TableQueryAuthResult([_simple_filter_json("text", "paimon")], None)
    search = query(docs).select(["_ROW_ID"]).with_score().order_by_score()._for_execution()
    with patch.object(FileSystemCatalog, "auth_table_query", return_value=auth):
        assert search._read_global_index_result(result).to_pylist() == [
            {"_ROW_ID": 1, "_score": 1.}, {"_ROW_ID": 3, "_score": 1.}]


@pytest.mark.parametrize("batch", [False, True])
def test_empty_result_keeps_score_schema(docs, batch):
    actual = query(docs, batch, pre_filter="id < 0").select(["id"]).with_score().order_by_score().to_arrow()
    for result in actual if batch else [actual]:
        assert result.num_rows == 0
        assert result.schema == pa.schema([("id", pa.int64()), ("_score", pa.float64())])


def test_batch_keeps_one_lookup_and_query_specific_scores(docs):
    original = ScanQuery._read_global_index_result
    calls = []

    def lookup(query, result):
        calls.append(True)
        return original(query, result)

    with patch.object(ScanQuery, "_read_global_index_result", lookup):
        actual = query(docs, True).select(["id"]).with_score().order_by_score().to_arrow()
    assert calls == [True]
    assert actual[0].to_pylist()[0] == {"id": 1, "_score": 1.}
    assert actual[1].to_pylist()[0] == {"id": 0, "_score": 1.}


@pytest.mark.parametrize("selector", ["snapshot", "tag"])
def test_metadata_only_keeps_historical_deletions(docs, selector):
    snapshot = docs.raw_table.snapshot_manager().get_latest_snapshot()
    docs.raw_table.create_tag("saved", snapshot_id=snapshot.id)
    options = {"snapshot_id": snapshot.id} if selector == "snapshot" else {"tag_name": "saved"}
    before = query(docs, **options).select(["_ROW_ID"]).with_score().order_by_score()
    expected = before.to_list()
    docs.delete("id = 1")
    assert before.to_list() == expected
    assert query(docs).select(["_ROW_ID"]).with_score().to_arrow().num_rows == 3


def test_commit_between_search_and_lookup_keeps_one_snapshot(docs):
    search = query(docs).select(["id", "text"]).with_score().order_by_score()
    expected = search.to_list()
    original = ScanQuery._read_global_index_result

    def lookup(execution, result):
        docs.update("id = 1", {"text": "changed"})
        return original(execution, result)

    with patch.object(ScanQuery, "_read_global_index_result", lookup):
        assert search.to_list() == expected
    assert search.to_list()[0]["text"] == "changed"


@pytest.mark.parametrize("name", [None, "", 1, "id", "_ROW_ID"])
def test_score_alias_validation(docs, name):
    with pytest.raises(ValueError, match="Score column name"):
        query(docs).with_score(name)


def test_scores_require_data_evolution(docs):
    docs.raw_table = docs.raw_table.copy({"data-evolution.enabled": "false"})
    with pytest.raises(NotImplementedError, match="data-evolution"):
        query(docs).with_score()
    with pytest.raises(NotImplementedError, match="data-evolution"):
        query(docs).order_by_score()


def test_full_text_and_hybrid_scores(docs):
    pytest.importorskip("paimon_ftindex")
    docs.raw_table.copy({"deletion-vectors.enabled": "false"}).create_global_index("text", "full-text")
    for search in [docs.search("paimon", column="text"), docs.search_hybrid([
            pm.vector_route("embedding", [0., 1.]), pm.text_route("paimon", column="text")])]:
        result = search.select(["id"]).with_score().order_by_score().limit(3).to_arrow()
        assert result.num_rows == 3
        assert result["_score"].to_pylist() == sorted(result["_score"].to_pylist(), reverse=True)
        assert all(score > 0 for score in result["_score"].to_pylist())


def test_inspecting_and_combining_hits_keeps_original_snapshot(docs):
    single = query(docs).select(["id"]).with_score()._for_execution()
    hits = single._execute_vector(single)
    if not is_rust_table(single._table):
        return
    from pypaimon.execution.native.read.native_search_plan import to_native_scored_result
    snapshot = hits._native_result.snapshot_id()
    first = hits.top_k(1)
    row_id = next(iter(first.results()))
    assert first.score_getter()(row_id) == hits.score_getter()(row_id)
    assert '_id_to_scores' not in vars(first)
    assert to_native_scored_result(first).snapshot_id() == snapshot
    merged = first.or_(hits)
    assert "_bitmap" not in vars(hits)
    assert merged._native_result.snapshot_id() == snapshot
    assert list(merged.results()) == list(hits.results())
    merged.results().remove_all_inplace(first.results())
    assert row_id not in to_native_scored_result(merged).row_ids()


def test_search_keeps_snapshot_in_native_plan_until_inspected(docs):
    if not is_rust_table(docs.raw_table):
        return
    with patch("pypaimon.execution.native.rust_table._snapshot",
               side_effect=AssertionError("Converted the captured snapshot to Python")):
        execution = query(docs).select(["id"])._for_execution()
        assert execution._table.pin_read_view() is execution._table
        assert execution.to_list()
    assert execution._table.resolve_snapshot().id == docs.raw_table.latest_snapshot().id


def test_batch_scan_does_not_capture_queries(docs):
    if not is_rust_table(docs.raw_table):
        return

    def scan(count):
        return (docs.raw_table.new_batch_vector_search_builder()
                .with_vector_column("embedding").with_limit(2)
                .with_query_vectors([[float(i), 0.0] for i in range(count)])
                .new_vector_search_scan())

    small = pickle.dumps(scan(1))
    large = pickle.dumps(scan(10000))
    assert len(large) == len(small)
    from pypaimon.execution.native.read.native_search_plan import _plan_to_native
    with patch("pypaimon.execution.native.read.native_search_plan._snapshot",
               side_effect=AssertionError("Deserialized the snapshot before inspection")):
        plan = pickle.loads(large).scan()
        native = _plan_to_native(plan, False)
    assert plan.snapshot().id == native.snapshot().id() == docs.raw_table.latest_snapshot().id
