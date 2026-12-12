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
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import sys
from unittest.mock import patch

import pytest

import pypaimon.multimodal as pm
from pypaimon.multimodal.lerobot import aggregate, append_recovery as recovery
from pypaimon.tests.lerobot_aggregate_test import rows, source


pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="LeRobot import requires Python 3.10+")


def _group(tmp_path, catalog="filesystem", request=None):
    options = {"warehouse": str(tmp_path / "warehouse")}
    if catalog == "rest":
        from pypaimon.multimodal.connection import MultimodalConnection
        conn = MultimodalConnection(request.getfixturevalue("native_rest_catalog"))
    else:
        if catalog == "jdbc":
            options.update(metastore="jdbc", uri="jdbc:sqlite:" + str(tmp_path / "catalog.db"),
                           **{"catalog-key": "recovery"})
        conn = pm.connect(options=options)
    conn.load_from_lerobot("robot", source(tmp_path / "old"))
    return conn, source(tmp_path / "next", frames=7)


def _tables(conn):
    return {name: conn.get_table("robot_" + name).raw_table for name in ("frames", "episodes", "datasets")}


@pytest.mark.parametrize("catalog", ["filesystem", "jdbc", "rest"])
@pytest.mark.parametrize("published", [False, True])
def test_lost_publication_response(tmp_path, request, catalog, published):
    conn, incoming = _group(tmp_path, catalog, request)
    tables = _tables(conn)
    before = {name: recovery._latest(table).id for name, table in tables.items()}
    append = aggregate._append_arrow

    def interrupt(*args, **kwargs):
        if published:
            append(*args, **kwargs)
        raise TimeoutError("lost response")

    with patch.object(aggregate, "_append_arrow", interrupt), pytest.raises(TimeoutError):
        conn.append_to_lerobot("robot", incoming)
    if not published:
        with pytest.raises(RuntimeError, match="uncertain outcome"):
            conn.recover_lerobot_append("robot")
        for name in ("frames", "episodes"):
            table = tables[name]
            table.file_io.delete(table.snapshot_manager().get_snapshot_path(before[name]), recursive=False)
    else:
        recorded = recovery._property(tables["datasets"], recovery._PUBLICATION)["snapshots"]
        for name in ("frames", "episodes"):
            assert recorded[name] == recovery._identity(recovery._latest(tables[name]))
    conn.recover_lerobot_append("robot", commits_resolved=True)
    assert rows(conn, "robot_frames").num_rows == (12 if published else 5)
    assert rows(conn, "robot_episodes").num_rows == (4 if published else 2)
    assert rows(conn, "robot_datasets").num_rows == (2 if published else 1)
    for table in tables.values():
        assert not table.list_tags()
    conn.append_to_lerobot("robot", incoming)


@pytest.mark.parametrize("legacy", [True, False])
def test_retry_after_second_rollback_fails(tmp_path, legacy):
    conn, incoming = _group(tmp_path)
    tables = _tables(conn)
    with patch.object(aggregate, "_append_arrow", side_effect=TimeoutError()), pytest.raises(TimeoutError):
        conn.append_to_lerobot("robot", incoming)
    if legacy:
        # Model an old writer with no pending marker or tags.
        recovery._cleanup(conn.catalog, tables, recovery.pending(tables["datasets"]))
        recovery._record(tables["datasets"], {})
    cls = type(tables["episodes"])
    rollback = cls.rollback_to

    def fail_second(table, target):
        if table.identifier == tables["episodes"].identifier:
            raise TimeoutError("second rollback")
        return rollback(table, target)

    with patch.object(cls, "rollback_to", fail_second), pytest.raises(TimeoutError, match="second rollback"):
        conn.recover_lerobot_append("robot", commits_resolved=True)
    assert rows(conn, "robot_frames").num_rows == 5
    assert rows(conn, "robot_episodes").num_rows == 4
    conn = pm.connect(options={"warehouse": str(tmp_path / "warehouse")})
    assert conn.recover_lerobot_append("robot", commits_resolved=True) == ["episodes"]
    assert rows(conn, "robot_episodes").num_rows == 2
    conn.append_to_lerobot("robot", incoming)
    assert rows(conn, "robot_frames").num_rows == 12


@pytest.mark.parametrize("component", ["frames", "datasets"])
def test_late_commit_blocks_retry(tmp_path, component):
    conn, incoming = _group(tmp_path)
    delayed = []
    commit, append = aggregate._commit_messages, aggregate._append_arrow

    def pause(*args, **kwargs):
        delayed.append((args, kwargs))
        raise TimeoutError("still running")

    operation = "_commit_messages" if component == "frames" else "_append_arrow"
    with patch.object(aggregate, operation, pause), pytest.raises(TimeoutError):
        conn.append_to_lerobot("robot", incoming)
    with pytest.raises(RuntimeError, match="pending"):
        conn.append_to_lerobot("robot", incoming)
    with pytest.raises(RuntimeError, match="uncertain outcome"):
        conn.recover_lerobot_append("robot")
    args, kwargs = delayed[0]
    if component == "frames":
        owner = _tables(conn)["frames"].new_batch_write_builder().new_commit()
        try:
            commit(owner, args[1], **kwargs)
        finally:
            owner.close()
    else:
        append(*args, **kwargs)
    conn.recover_lerobot_append("robot", commits_resolved=True)
    assert rows(conn, "robot_frames").num_rows == (5 if component == "frames" else 12)


def test_old_user_tags_and_expired_publication(tmp_path):
    conn, incoming = _group(tmp_path)
    tables = _tables(conn)
    old = "__paimon_lerobot_append_dataset_v1"
    tables["datasets"].create_tag(old)
    shared = "__paimon_lerobot_append_published_v1"
    snapshots = conn.create_lerobot_tag("robot", shared)
    conn.append_to_lerobot("robot", incoming)
    table = tables["datasets"]
    published = recovery._latest(table)
    recovery._record(table, {})
    table.file_io.delete(table.snapshot_manager().get_snapshot_path(published.id), recursive=False)
    assert conn.recover_lerobot_append("robot", commits_resolved=True) == []
    conn.append_to_lerobot("robot", incoming)
    for name, table in tables.items():
        assert table.tag_manager().get(shared).id == snapshots[name]
    assert tables["datasets"].tag_manager().get(old).id == snapshots["datasets"]


@pytest.mark.parametrize("independent", ["tag", "commit"])
def test_recovery_preserves_independent_changes(tmp_path, independent):
    conn, incoming = _group(tmp_path)
    with patch.object(aggregate, "_append_arrow", side_effect=TimeoutError()), pytest.raises(TimeoutError):
        conn.append_to_lerobot("robot", incoming)
    table = _tables(conn)["episodes"]
    if independent == "tag":
        table.create_tag("user")
    else:
        recovery._record(table, {})
    with pytest.raises(RuntimeError, match="tagged|independent"):
        conn.recover_lerobot_append("robot", commits_resolved=True)
    assert rows(conn, "robot_frames").num_rows == 12
    assert rows(conn, "robot_episodes").num_rows == 4
    if independent == "tag":
        assert "user" in table.list_tags()


@pytest.mark.parametrize("failed_pin", [1, 2])
def test_partial_tag_creation(tmp_path, failed_pin):
    conn, incoming = _group(tmp_path)
    create = recovery._create_tag
    calls = []

    def interrupt(*args):
        calls.append(args)
        if len(calls) == failed_pin:
            raise TimeoutError("pin failed")
        return create(*args)

    with patch.object(recovery, "_create_tag", interrupt), pytest.raises(TimeoutError, match="pin failed"):
        conn.append_to_lerobot("robot", incoming)
    assert conn.recover_lerobot_append("robot", commits_resolved=True) == []
    assert not any(table.list_tags() for table in _tables(conn).values())
    conn.append_to_lerobot("robot", incoming)
    assert rows(conn, "robot_frames").num_rows == 12
