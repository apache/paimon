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
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import pypaimon.multimodal as pm
from pypaimon.tests.lerobot_aggregate_test import rows, source
from pypaimon.tests.lerobot_aggregate_test import ray_cluster  # noqa: F401


def unresolved_source(root, video=False):
    uri = source(root, video=video)
    (root / "meta/subtasks.parquet").unlink()
    path = root / "data/chunk-000/file-000.parquet"
    data = pq.read_table(path)
    data = data.set_column(data.schema.get_field_index("subtask_index"),
                           "subtask_index", pa.array([17, None, 42, 17, 42], type=pa.int64()))
    pq.write_table(data, path)
    return uri


@pytest.mark.parametrize("multiple", [False, True])
@pytest.mark.parametrize("video", [False, True])
def test_missing_vocabulary_preserves_frames_and_reader(tmp_path, multiple, video):
    pytest.importorskip("torch")
    pytest.importorskip("datasets")
    uri = unresolved_source(tmp_path / "source", video)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", [uri] if multiple else uri, tag_name="train")
    data = rows(conn, "robot_frames").sort_by("index")
    assert data["subtask_index"].to_pylist() == [17, None, 42, 17, 42]
    assert rows(conn, "robot_datasets")["subtasks"].to_pylist() == [None]
    reader = pm.PaimonLeRobotDataset(conn.get_table("robot_frames"),
                                     tag_name="train", video_backend="pyav")
    try:
        assert reader[0]["subtask_index"].item() == 17
        assert reader[0]["subtask"] is None
        assert reader[1]["subtask_index"] is None
        assert reader[1]["subtask"] is None
        assert reader.meta.subtasks is None
        assert "subtask_index" not in reader.meta.stats
        batch = next(iter(reader.to_dataloader(batch_size=2, num_workers=0)))
        assert batch["subtask_index"].tolist() == [17, -1]
        assert batch["subtask_index_is_valid"].tolist() == [True, False]
        if video:
            assert tuple(reader[0]["camera"].shape) == (3, 16, 16)
    finally:
        reader.close()


@pytest.mark.parametrize("append", [False, True])
@pytest.mark.parametrize("missing_first", [False, True])
def test_partial_vocabularies_do_not_remap_unresolved_ids(tmp_path, append, missing_first):
    pytest.importorskip("torch")
    pytest.importorskip("datasets")
    known = source(tmp_path / "known")
    unknown = unresolved_source(tmp_path / "unknown")
    sources = [unknown, known] if missing_first else [known, unknown]
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    if append:
        conn.load_from_lerobot("robot", sources[0], tag_name="before")
        conn.append_to_lerobot("robot", sources[1], tag_name="after")
    else:
        conn.load_from_lerobot("robot", sources, tag_name="after")
    reader = pm.PaimonLeRobotDataset(conn.get_table("robot_frames"), tag_name="after")
    try:
        expected = ([17, None, 42, 17, 42] + [0, 1, 0, 1, 0] if missing_first
                    else [0, 1, 0, 1, 0] + [17, None, 42, 17, 42])
        assert [None if reader[i]["subtask_index"] is None
                else reader[i]["subtask_index"].item() for i in range(10)] == expected
        assert all(reader[i]["subtask"] is None for i in range(10))
        assert reader.meta.subtasks is None
        datasets = rows(conn, "robot_datasets")
        assert sum(value is None for value in datasets["subtasks"].to_pylist()) == 1
        for row in datasets.to_pylist():
            if row["subtasks"] is None:
                assert "subtask_index" not in json.loads(row["__paimon_lerobot_read_control_stats"])
        assert "subtask_index" not in reader.meta.stats
    finally:
        reader.close()


def test_present_vocabulary_still_rejects_invalid_ids(tmp_path):
    uri = source(tmp_path / "source")
    path = tmp_path / "source/data/chunk-000/file-000.parquet"
    data = pq.read_table(path)
    data = data.set_column(data.schema.get_field_index("subtask_index"),
                           "subtask_index", pa.array([99] * 5, type=pa.int64()))
    pq.write_table(data, path)
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    with pytest.raises(ValueError, match="subtask_index 99 outside"):
        conn.load_from_lerobot("robot", uri)


def test_partial_vocabulary_still_validates_known_dictionary():
    from pypaimon.multimodal.lerobot.dataset import _source_vocabulary

    info = json.dumps({"features": {"subtask_index": {}}})
    sources = [{"info": info, "subtasks": [{"subtask_index": 99, "subtask": "bad"}]},
               {"info": info, "subtasks": None}]
    with pytest.raises(ValueError, match="invalid subtasks metadata"):
        _source_vocabulary(sources, "subtask")


@pytest.mark.usefixtures("ray_cluster")
def test_missing_vocabulary_with_ray(tmp_path):
    uri = unresolved_source(tmp_path / "source")
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    conn.load_from_lerobot("robot", uri, parallelism=2, batch_size=2)
    assert rows(conn, "robot_frames").sort_by("index")["subtask_index"].to_pylist() \
        == [17, None, 42, 17, 42]
