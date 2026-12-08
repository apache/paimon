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

"""Prepare tables with one LeRobot version, then test resume with another."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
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
    if case.endswith("images"):
        return {"camera": {"dtype": "image", "shape": (4, 5, 3),
                           "names": ["height", "width", "channels"]}}
    return {"action": {"dtype": "float32", "shape": (1,), "names": None}}


def _write_episodes(writer, case, values):
    for value in values:
        frame = {"task": "inspect"}
        if case.endswith("images"):
            frame["camera"] = np.full((4, 5, 3), value, np.uint8)
            if case == "textured_images":
                frame["camera"][2:] = 255 - value
        else:
            frame["action"] = np.array([value], np.float32)
        for _ in range(256 if case.endswith("images") else 4):
            writer.add_frame(frame)
        writer.save_episode()


def _source_tables(root):
    version = Version(lerobot.__version__)
    assert version in (Version("0.4.4"), Version("0.6.1")) or Version("0.7") <= version < Version("0.8")
    conn = connect(options={"warehouse": str(root)})
    for case, values in (("images", [0]), ("numeric", [0, 10]), ("textured_images", [0])):
        writer = PaimonLeRobotWriter(conn, case, fps=10, features=_features(case))
        _write_episodes(writer, case, values)
        writer.finalize()
    (root / "lerobot-version.json").write_text(json.dumps(lerobot.__version__))


@pytest.fixture
def source_connection(tmp_path):
    root = os.environ.get("PYPAIMON_LEROBOT_SOURCE_WAREHOUSE")
    if root is None:
        pytest.skip("Requires tables prepared with another LeRobot version")
    source_version = Version(json.loads((Path(root) / "lerobot-version.json").read_text()))
    current_version = Version(lerobot.__version__)
    assert ((source_version < Version("0.7") <= current_version)
            or (current_version < Version("0.5") and source_version >= Version("0.7")))
    target = tmp_path / "warehouse"
    shutil.copytree(root, target)
    return connect(options={"warehouse": str(target)}), source_version


@pytest.mark.parametrize("case, old_values, new_value", [
    ("images", [0], 255),
    ("numeric", [0, 10], 20),
])
def test_resume_across_versions_matches_current_statistics(source_connection, case, old_values, new_value):
    conn, source_version = source_connection
    current_version = Version(lerobot.__version__)
    before = _dataset_row(conn, case)
    old_stats = json.loads(before["stats"])
    if case == "images":
        assert old_stats["camera"]["count"] == [256 if source_version >= Version("0.7") else 100]
    elif source_version >= Version("0.7"):
        np.testing.assert_allclose(old_stats["action"]["q50"], 0, atol=1e-9)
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
        assert actual["camera"]["count"] == [512 if current_version >= Version("0.7") else 200]
    else:
        np.testing.assert_allclose(actual["action"]["q50"],
                                   0 if current_version >= Version("0.7") else 10, atol=1e-9)
    episodes_after = sorted(_catalog_rows(conn, case + "_episodes"), key=lambda row: row["episode_index"])
    assert episodes_after[:len(episodes_before)] == sorted(episodes_before, key=lambda row: row["episode_index"])
    snapshot_id = frames.snapshot_manager().get_latest_snapshot().id
    with patch.object(type(frames), "new_read_builder", metadata_only):
        PaimonLeRobotWriter(conn, case, fps=10, features=_features(case)).finalize()
    assert frames.snapshot_manager().get_latest_snapshot().id == snapshot_id


def test_resume_preserves_historical_image_estimates(source_connection):
    conn, source_version = source_connection
    current_version = Version(lerobot.__version__)
    case = "textured_images"
    before = _catalog_rows(conn, case + "_episodes")
    stored_std = np.asarray(before[0]["stats/camera/std"])
    # In 0.4.4 the uint8 square overflows, so the half-black/half-white std is zero.
    # 0.6.1 retains float32 rounding in its otherwise correct estimate.
    np.testing.assert_allclose(stored_std, 0 if source_version == Version("0.4.4") else 0.5, atol=1e-5)
    writer = PaimonLeRobotWriter(conn, case, fps=10, features=_features(case))
    _write_episodes(writer, case, [0])
    writer.finalize()
    actual = json.loads(_dataset_row(conn, case)["stats"])["camera"]
    current_std = 0 if current_version == Version("0.4.4") else 0.5
    expected_std = np.sqrt((stored_std ** 2 + current_std ** 2) / 2)
    np.testing.assert_allclose(actual["std"], expected_std)
    assert actual["count"] == [512 if current_version >= Version("0.7") else 200]
    after = sorted(_catalog_rows(conn, case + "_episodes"), key=lambda row: row["episode_index"])
    assert after[:len(before)] == before

    reference = PaimonLeRobotWriter(conn, "textured_reference", fps=10, features=_features(case))
    _write_episodes(reference, case, [0, 0])
    reference.finalize()
    fresh_std = json.loads(_dataset_row(conn, "textured_reference")["stats"])["camera"]["std"]
    np.testing.assert_allclose(fresh_std, 0 if current_version == Version("0.4.4") else 0.5)


@pytest.mark.parametrize("feature", ["index", "action"])
def test_resume_preserves_dataset_consistency_check(source_connection, feature):
    conn, _ = source_connection
    datasets = conn.get_table("numeric_datasets").raw_table
    row = _dataset_row(conn, "numeric")
    stats = json.loads(row["stats"])
    stats[feature]["count"] = [1]
    row["stats"] = json.dumps(stats)
    _overwrite_arrow(datasets, pa.Table.from_pylist([row], schema=_target_schema(datasets)))
    with pytest.raises(ValueError, match="stats metadata is inconsistent"):
        PaimonLeRobotWriter(conn, "numeric", fps=10, features=_features("numeric"))


def _fail_upgrade(root, component):
    assert Version(lerobot.__version__) >= Version("0.7")
    conn = connect(options={"warehouse": str(root)})
    writer = PaimonLeRobotWriter(conn, "images", fps=10, features=_features("images"))
    _write_episodes(writer, "images", [255])
    write_type = type(writer._table_write)
    prepare = write_type.prepare_commit
    target = conn.get_table(component).raw_table.table_path if component != "alter" else None

    def fail_prepare(table_write):
        if table_write.table.table_path == target:
            raise OSError("injected upgrade failure")
        return prepare(table_write)

    failure = (patch.object(conn.catalog, "alter_table", side_effect=PermissionError("injected upgrade failure"))
               if component == "alter" else patch.object(write_type, "prepare_commit", fail_prepare))
    with failure:
        with pytest.raises(OSError, match="injected upgrade failure"):
            writer.finalize()


def _previous_writer_action(root, action):
    import pypaimon

    assert Version(lerobot.__version__) == Version("0.6.1")
    assert Path(pypaimon.__file__).resolve().parent == Path(os.environ["PYTHONPATH"]).resolve() / "pypaimon"
    conn = connect(options={"warehouse": str(root)})
    if action == "reject":
        for case in ("images", "numeric", "textured_images"):
            with pytest.raises(ValueError, match="datasets companion schema"):
                PaimonLeRobotWriter(conn, case, fps=10, features=_features(case))
    else:
        assert action in ("create", "append")
        writer = PaimonLeRobotWriter(conn, "images", fps=10, features=_features("images"))
        _write_episodes(writer, "images", [0 if action == "create" else 255])
        writer.finalize()
        if action == "append":
            stats = json.loads(_dataset_row(conn, "images")["stats"])["camera"]
            assert stats["count"] == [200]
            np.testing.assert_allclose(stats["mean"], 0.5)


def _check_previous_writer(root, previous_package, legacy_python):
    assert Version(lerobot.__version__) >= Version("0.7")
    previous_env = dict(os.environ, PYTHONPATH=str(previous_package))

    def previous_writer(warehouse, action):
        subprocess.run([legacy_python, __file__, "--previous-writer", str(warehouse), action],
                       env=previous_env, check=True, timeout=120)

    with tempfile.TemporaryDirectory() as warehouse:
        protected = Path(warehouse) / "protected"
        shutil.copytree(root, protected)
        conn = connect(options={"warehouse": str(protected)})
        tables = [conn.get_table(case + suffix).raw_table
                  for case in ("images", "numeric", "textured_images")
                  for suffix in ("", "_episodes", "_datasets")]
        for maintenance in (None, 0, 2):
            if maintenance is not None:
                for table in tables[maintenance::3]:
                    column = "task_index" if maintenance == 0 else "id"
                    assert table.create_global_index(column) > 0
                    assert table.snapshot_manager().get_latest_snapshot().properties is None
            snapshots = [table.snapshot_manager().get_latest_snapshot().id for table in tables]
            previous_writer(protected, "reject")
            assert [table.snapshot_manager().get_latest_snapshot().id for table in tables] == snapshots
        for case, datasets in zip(("images", "numeric", "textured_images"), tables[2::3]):
            row = _dataset_row(conn, case)
            row["writer_format_version"] = 3
            _overwrite_arrow(datasets, pa.Table.from_pylist([row], schema=_target_schema(datasets)))
            with pytest.raises(ValueError, match="Unsupported LeRobot writer format version 3"):
                PaimonLeRobotWriter(conn, case, fps=10, features=_features(case))

    with tempfile.TemporaryDirectory() as warehouse:
        previous_writer(warehouse, "create")
        for component in ("images", "images_episodes", "alter"):
            with tempfile.TemporaryDirectory() as failed_root:
                target = Path(failed_root) / "warehouse"
                shutil.copytree(warehouse, target)
                failed_conn = connect(options={"warehouse": str(target)})
                tables = [failed_conn.get_table("images" + suffix).raw_table
                          for suffix in ("", "_episodes", "_datasets")]
                before = [(table.snapshot_manager().get_latest_snapshot().id, table.table_schema.id)
                          for table in tables]
                _fail_upgrade(target, component)
                tables = [failed_conn.catalog.get_table(table.identifier) for table in tables]
                assert [(table.snapshot_manager().get_latest_snapshot().id, table.table_schema.id)
                        for table in tables] == before, component
                with tempfile.TemporaryDirectory() as retry_root:
                    retry = Path(retry_root) / "warehouse"
                    shutil.copytree(target, retry)
                    retry_conn = connect(options={"warehouse": str(retry)})
                    resumed = PaimonLeRobotWriter(retry_conn, "images", fps=10, features=_features("images"))
                    _write_episodes(resumed, "images", [255])
                    resumed.finalize()
                    stats = json.loads(_dataset_row(retry_conn, "images")["stats"])["camera"]
                    assert stats["count"] == [512]
                    np.testing.assert_allclose(stats["mean"], 0.5)
                previous_writer(target, "append")
        with tempfile.TemporaryDirectory() as compatible:
            subprocess.run([legacy_python, __file__, compatible], check=True, timeout=120)
            previous_writer(compatible, "append")
    print("Previous writer maintenance and failed-upgrade checks passed; legacy continuation passed")


if __name__ == "__main__":
    if sys.argv[1] == "--check-previous-writer":
        _check_previous_writer(Path(sys.argv[2]), Path(sys.argv[3]), sys.argv[4])
    elif sys.argv[1] == "--previous-writer":
        _previous_writer_action(Path(sys.argv[2]), sys.argv[3])
    else:
        _source_tables(Path(sys.argv[1]))
