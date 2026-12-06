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

"""Run as a script with 0.6.1 to prepare tables, then test their upgrade with 0.7."""

import json
import os
import shutil
import sys
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pyarrow as pa
import pytest
from packaging.version import Version

from pypaimon.multimodal import connect
from pypaimon.multimodal.lerobot import PaimonLeRobotWriter
from pypaimon.multimodal.lerobot.metadata import _overwrite_arrow
from pypaimon.multimodal.table import _target_schema
from pypaimon.tests.multimodal_lerobot_writer_test import _catalog_rows, _dataset_row

lerobot = pytest.importorskip("lerobot")


def _features(case):
    if case == "images":
        return {"camera": {"dtype": "image", "shape": (4, 5, 3),
                           "names": ["height", "width", "channels"]}}
    return {"action": {"dtype": "float32", "shape": (1,), "names": None}}


def _write_episodes(writer, case, values):
    for value in values:
        frame = {"task": "inspect"}
        if case == "images":
            frame["camera"] = np.full((4, 5, 3), value, np.uint8)
        else:
            frame["action"] = np.array([value], np.float32)
        for _ in range(256 if case == "images" else 4):
            writer.add_frame(frame)
        writer.save_episode()


def _legacy_tables(root):
    assert lerobot.__version__ == "0.6.1", "Prepare the upgrade input with real LeRobot 0.6.1"
    conn = connect(options={"warehouse": str(root)})
    for case, values in (("images", [0]), ("numeric", [0, 10])):
        writer = PaimonLeRobotWriter(conn, case, fps=10, features=_features(case))
        _write_episodes(writer, case, values)
        writer.finalize()
    (root / "lerobot-version.json").write_text(json.dumps(lerobot.__version__))


@pytest.fixture
def legacy_connection(tmp_path):
    root = os.environ.get("PYPAIMON_LEROBOT_LEGACY_WAREHOUSE")
    if root is None or Version(lerobot.__version__) < Version("0.7"):
        pytest.skip("Requires tables prepared with 0.6.1 and a 0.7 runtime")
    assert json.loads((Path(root) / "lerobot-version.json").read_text()) == "0.6.1"
    target = tmp_path / "warehouse"
    shutil.copytree(root, target)
    return connect(options={"warehouse": str(target)})


@pytest.mark.parametrize("case, old_values, new_value", [
    ("images", [0], 255),
    ("numeric", [0, 10], 20),
])
def test_resume_061_with_07_matches_fresh_statistics(legacy_connection, case, old_values, new_value):
    conn = legacy_connection
    before = _dataset_row(conn, case)
    old_stats = json.loads(before["stats"])
    if case == "images":
        assert old_stats["camera"]["count"] == [100]
    else:
        assert 4 < old_stats["action"]["q50"][0] < 6
    episodes_before = _catalog_rows(conn, case + "_episodes")
    frames = conn.get_table(case).raw_table
    snapshot_id = frames.snapshot_manager().get_latest_snapshot().id
    new_read_builder = type(frames).new_read_builder

    def metadata_only(table, *args, **kwargs):
        assert table.table_path != frames.table_path, "Resume must only read metadata"
        return new_read_builder(table, *args, **kwargs)

    with patch.object(type(frames), "new_read_builder", metadata_only):
        writer = PaimonLeRobotWriter(conn, case, fps=10, features=_features(case))
    assert frames.snapshot_manager().get_latest_snapshot().id == snapshot_id
    assert _dataset_row(conn, case) == before
    _write_episodes(writer, case, [new_value])
    assert _dataset_row(conn, case) == before
    writer.finalize()

    reference = PaimonLeRobotWriter(conn, "reference", fps=10, features=_features(case))
    _write_episodes(reference, case, old_values + [new_value])
    reference.finalize()
    actual = json.loads(_dataset_row(conn, case)["stats"])
    expected = json.loads(_dataset_row(conn, "reference")["stats"])
    for feature, stats in expected.items():
        for name, value in stats.items():
            np.testing.assert_allclose(actual[feature][name], value, atol=1e-9)
    if case == "images":
        np.testing.assert_allclose(actual["camera"]["mean"], 0.5)
        assert actual["camera"]["count"] == [512]
    else:
        np.testing.assert_allclose(actual["action"]["q50"], 0, atol=1e-9)
    episodes_after = sorted(_catalog_rows(conn, case + "_episodes"), key=lambda row: row["episode_index"])
    assert episodes_after[:len(episodes_before)] == sorted(episodes_before, key=lambda row: row["episode_index"])
    snapshot_id = frames.snapshot_manager().get_latest_snapshot().id
    with patch.object(type(frames), "new_read_builder", metadata_only):
        PaimonLeRobotWriter(conn, case, fps=10, features=_features(case)).finalize()
    assert frames.snapshot_manager().get_latest_snapshot().id == snapshot_id


def test_upgrade_preserves_dataset_consistency_check(legacy_connection):
    conn = legacy_connection
    datasets = conn.get_table("numeric_datasets").raw_table
    row = _dataset_row(conn, "numeric")
    stats = json.loads(row["stats"])
    stats["index"]["count"] = [1]
    row["stats"] = json.dumps(stats)
    _overwrite_arrow(datasets, pa.Table.from_pylist([row], schema=_target_schema(datasets)))
    with pytest.raises(ValueError, match="stats metadata is inconsistent"):
        PaimonLeRobotWriter(conn, "numeric", fps=10, features=_features("numeric"))


if __name__ == "__main__":
    _legacy_tables(Path(sys.argv[1]))
