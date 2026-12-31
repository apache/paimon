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
import multiprocessing
from unittest.mock import patch

import pyarrow as pa
import pytest

import pypaimon.multimodal as pm
from pypaimon.table.table_factory import is_rust_table
from pypaimon.multimodal.lerobot.reader import _PaimonTableFrameReader
from pypaimon.execution.native.runtime import native_runtime_available
from pypaimon.execution.native.read.plan import native_plan

pytest.importorskip("torch")


def _read_in_worker(reader, output):
    try:
        assert is_rust_table(reader._table)
        assert reader._locator.snapshot_id == reader.snapshot_id
        output.put(reader.read_indices([10, 40], ["index"])["index"].to_pylist())
    finally:
        reader.close()


@pytest.fixture
def frames(tmp_path):
    conn = pm.connect(options={"warehouse": str(tmp_path)})
    table = conn.create_table("frames", data=pa.table({
        "index": [10, 20, 30], "value": [1, 2, 3],
    }), options={
        "row-tracking.enabled": "true",
        "data-evolution.enabled": "true",
        "global-index.enabled": "true",
        "bucket": "-1",
    })
    table.raw_table.create_global_index("index", index_type="btree")
    return table


def reader(table, **options):
    return _PaimonTableFrameReader(
        table.raw_table.copy(options), columns=["index", "value"])


@pytest.mark.execution_defaults
@pytest.mark.skipif(not native_runtime_available(), reason="native reader required")
def test_indexed_frame_lookup_skips_initial_scan_and_split_expansion(frames):
    with patch("pypaimon.execution.native.read.plan.native_plan", side_effect=AssertionError("Eager scan")):
        current = _PaimonTableFrameReader(frames.raw_table, columns=["index", "value"], require_index=True)
    try:
        with patch("pypaimon_rust.Plan.splits", side_effect=AssertionError("Expanded native splits")):
            assert current.read_indices([20], ["index"])["index"].to_pylist() == [20]
    finally:
        current.close()


@pytest.mark.execution_defaults
@pytest.mark.skipif(not native_runtime_available(), reason="native reader required")
def test_required_index_distinguishes_pruned_files_from_empty_index_hits(tmp_path):
    table = pm.connect(options={"warehouse": str(tmp_path), "native.enabled": "true"}).create_table(
        "frames", data=pa.table({"index": [10, 20, 30]}),
        options={"row-tracking.enabled": "true", "data-evolution.enabled": "true",
                 "global-index.enabled": "true", "bucket": "-1"}).raw_table

    def read(key):
        current = _PaimonTableFrameReader(table, columns=["index"], require_index=True)
        try:
            return current.read_indices([key], ["index"])["index"].to_pylist()
        finally:
            current.close()

    for key in (20, 999):
        with pytest.raises(RuntimeError, match="requires a readable global index"):
            read(key)
    table.create_global_index("index", index_type="btree")
    assert read(20) == [20]
    assert read(15) == read(999) == []


@pytest.mark.execution_defaults
@pytest.mark.skipif(not native_runtime_available(), reason="native reader required")
def test_frame_lookup_keeps_residual_and_snapshot(frames):
    # The index covers the original rows, not this append.
    frames.add(pa.table({"index": [40, 50], "value": [4, 5]}))
    current = reader(frames)
    assert is_rust_table(current._table)
    frames.add(pa.table({"index": [60], "value": [6]}))
    native_plans = []

    def checked_plan(*args, **kwargs):
        plan = native_plan(*args, **kwargs)
        native_plans.append(plan)
        return plan

    try:
        assert current._locator.snapshot_id == current.snapshot_id
        with patch("pypaimon.execution.native.read.plan.native_plan", side_effect=checked_plan):
            for indices, expected in [([40, 20, 40], [20, 40]),
                                      ([60, 99], []), ([], [])]:
                result = current.read_indices(indices, ["value", "index"])
                assert result.column_names == ["value", "index"]
                assert sorted(result["index"].to_pylist()) == expected
            assert len(native_plans) == 3
            assert all(plan.snapshot_id() == current.snapshot_id for plan in native_plans)
    finally:
        current.close()


@pytest.mark.execution_defaults
@pytest.mark.skipif(not native_runtime_available(), reason="native reader required")
def test_frame_lookup_preserves_tag_after_pickle(frames):
    frames.raw_table.create_tag("training")
    current = reader(frames, **{
        "scan.tag-name": "training",
    })
    restored = pickle.loads(pickle.dumps(current))
    frames.add(pa.table({"index": [40], "value": [4]}))
    try:
        assert current.snapshot_id == restored.snapshot_id
        assert restored.read_indices([10, 40], ["index"])["index"].to_pylist() == [10]
    finally:
        current.close()
        restored.close()


@pytest.mark.execution_defaults
@pytest.mark.skipif(not native_runtime_available(), reason="native reader required")
def test_frame_lookup_in_spawn_worker(frames):
    current = reader(frames)
    frames.add(pa.table({"index": [40], "value": [4]}))
    context = multiprocessing.get_context("spawn")
    output = context.Queue()
    process = context.Process(target=_read_in_worker, args=(current, output))
    try:
        process.start()
        assert output.get(timeout=30) == [10]
        process.join(timeout=30)
        assert process.exitcode == 0
    finally:
        if process.is_alive():
            process.terminate()
            process.join()
        output.close()
        current.close()


@pytest.mark.execution_defaults
def test_explicit_python_keeps_cached_lookup_without_runtime(frames):
    from pypaimon import Table
    with patch("pypaimon.execution.native.runtime.native_runtime_available", return_value=False):
        table = Table.from_path(frames.raw_table.location(), {"native.enabled": False})
        current = _PaimonTableFrameReader(table, columns=["index", "value"])
        try:
            with patch.object(current._locator, "locate_predicate", wraps=current._locator.locate_predicate) as locate:
                assert current.read_indices([30], ["value"])["value"].to_pylist() == [3]
                locate.assert_called_once()
        finally:
            current.close()


@pytest.mark.execution_defaults
@pytest.mark.skipif(not native_runtime_available(), reason="native reader required")
def test_plan_failure_does_not_restart_python_lookup(frames):
    current = reader(frames)
    try:
        with patch("pypaimon.execution.native.read.plan.native_plan",
                   side_effect=RuntimeError("unavailable")), \
                patch("pypaimon.execution.python.read.lerobot._FrameLocator") as locate:
            with pytest.raises(RuntimeError, match="unavailable"):
                current.read_indices([20], ["value"])
            locate.assert_not_called()
    finally:
        current.close()


@pytest.mark.python_only
@pytest.mark.parametrize("options", [
    {},
    {},
])
@pytest.mark.parametrize("scalar_options, expected", [
    ({}, [2, 4]),
    ({"scalar-index.search-mode": "fast"}, [2]),
])
def test_explicit_python_lookup_is_preserved(frames, options, scalar_options, expected):
    frames.add(pa.table({"index": [40, 50], "value": [4, 5]}))
    current = reader(frames, **options, **scalar_options)
    try:
        assert not is_rust_table(current._table)
        with patch.object(current._locator, "locate_predicate", wraps=current._locator.locate_predicate) as locate:
            assert sorted(current.read_indices([20, 40], ["value"])["value"].to_pylist()) == expected
            locate.assert_called_once()
    finally:
        current.close()


@pytest.mark.python_only
@pytest.mark.parametrize("available", [False, True])
def test_indexed_reader_preserves_python_default_and_table_options(frames, available):
    original = dict(frames.raw_table.options.to_map())
    with patch("pypaimon.execution.native.runtime.native_runtime_available", return_value=available):
        current = reader(frames)
    try:
        assert not is_rust_table(current._table)
        assert frames.raw_table.options.to_map() == original
        with patch.object(current._locator, "locate_predicate", wraps=current._locator.locate_predicate) as locate:
            assert current.read_indices([30], ["value"])["value"].to_pylist() == [3]
            locate.assert_called_once()
    finally:
        current.close()


@pytest.mark.execution_defaults
@pytest.mark.skipif(not native_runtime_available(), reason="native reader required")
def test_unsupported_native_plan_does_not_start_python_index_scanner(frames):
    from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import (
        DataEvolutionGlobalIndexScanner)
    frames.add(pa.table({"index": [40], "value": [4]}))
    current = reader(frames)
    try:
        assert is_rust_table(current._table)
        with patch("pypaimon.execution.native.read.plan.native_plan",
                   side_effect=NotImplementedError("native.enabled=false")), \
                patch.object(DataEvolutionGlobalIndexScanner, "create",
                             wraps=DataEvolutionGlobalIndexScanner.create) as create:
            with pytest.raises(NotImplementedError, match='native.enabled=false'):
                current.read_indices([20], ["value"])
            create.assert_not_called()
    finally:
        current.close()


@pytest.mark.execution_defaults
@pytest.mark.skipif(not native_runtime_available(), reason="native reader required")
@pytest.mark.parametrize("denied", [False, True])
def test_lookup_preserves_query_authorization(frames, denied):
    from pypaimon.execution.native.read.plan import native_plan
    current = reader(frames)
    try:
        with patch("pypaimon.execution.native.read.plan.native_plan",
                   side_effect=PermissionError("denied") if denied else native_plan) as plan, \
                patch("pypaimon.execution.python.read.table_scan.authorize",
                      side_effect=AssertionError("Python authorization")), \
                patch("pypaimon.execution.python.read.lerobot._FrameLocator", side_effect=AssertionError("bypass")):
            if denied:
                with pytest.raises(PermissionError, match="denied"):
                    current.read_indices([20], ["value"])
            else:
                assert current.read_indices([20], ["value"])["value"].to_pylist() == [2]
            plan.assert_called_once()
    finally:
        current.close()


@pytest.mark.execution_defaults
@pytest.mark.skipif(not native_runtime_available(), reason="native reader required")
def test_pickled_native_reader_retains_snapshot_and_projection(frames):
    frames.add(pa.table({"index": [40], "value": [4]}))
    current = reader(frames)
    restored = pickle.loads(pickle.dumps(current))
    assert restored._locator.snapshot_id == restored.snapshot_id
    frames.add(pa.table({"index": [60], "value": [6]}))
    try:
        for unused in range(3):
            result = restored.read_indices([10, 40, 60], ["value", "index"])
            assert result.column_names == ["value", "index"]
            assert sorted(result["index"].to_pylist()) == [10, 40]
            assert sorted(result["value"].to_pylist()) == [1, 4]
    finally:
        current.close()
        restored.close()


@pytest.mark.execution_defaults
@pytest.mark.skipif(not native_runtime_available(), reason="native reader required")
def test_pickled_reader_rejects_unsupported_native_plan(tmp_path):
    from pypaimon.catalog.table_query_auth import TableQueryAuthResult
    from pypaimon.read.table_scan import TableScan

    conn = pm.connect(options={"warehouse": str(tmp_path)})
    table = conn.create_table("projected_frames", data=pa.table({
        "index": [10, 20, 30],
        "value": [1, 2, 3],
        "secret": [4, 5, 6],
    }), options={
        "row-tracking.enabled": "true",
        "data-evolution.enabled": "true",
        "global-index.enabled": "true",
        "bucket": "-1",
    })
    table.raw_table.create_global_index("index", index_type="btree")
    selected = []

    def authorize(columns):
        selected.append(columns)
        if "secret" in columns:
            raise PermissionError("secret column denied")
        return TableQueryAuthResult(None, None)

    original_init = TableScan.__init__

    def init_with_auth(scan, *args, **kwargs):
        original_init(scan, *args, **kwargs)
        scan._execution._query_auth_fn = authorize

    with patch.object(TableScan, "__init__", init_with_auth):
        current = reader(table)
    restored = pickle.loads(pickle.dumps(current))
    try:
        assert restored._locator.snapshot_id == restored.snapshot_id
        with patch.object(TableScan, "__init__", init_with_auth), \
                patch("pypaimon.execution.native.read.plan.native_plan",
                      side_effect=NotImplementedError("native.enabled=false")):
            with pytest.raises(NotImplementedError, match='native.enabled=false'):
                restored.read_indices([20], ["value"])
        assert all("secret" not in columns for columns in selected)
    finally:
        current.close()
        restored.close()


@pytest.mark.python_only
def test_pickled_python_locator_keeps_planned_splits(frames):
    current = reader(frames)
    restored = pickle.loads(pickle.dumps(current))
    try:
        assert restored._locator._splits is not None
        assert restored.read_indices([20], ["value"])["value"].to_pylist() == [2]
    finally:
        current.close()
        restored.close()
