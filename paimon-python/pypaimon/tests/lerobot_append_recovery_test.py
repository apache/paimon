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

from pypaimon.multimodal.connection import MultimodalConnection
from pypaimon.multimodal.lerobot import aggregate, append_recovery as recovery
from pypaimon.tests.lerobot_aggregate_test import rows, source


pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="LeRobot import requires Python 3.10+")


def _group(tmp_path, catalog):
    conn = MultimodalConnection(catalog)
    conn.load_from_lerobot("robot", source(tmp_path / "old"))
    return conn, source(tmp_path / "next", frames=7)


def _tables(conn):
    return {name: conn.get_table("robot_" + name).raw_table for name in ("frames", "episodes", "datasets")}


@pytest.mark.parametrize("published", [False, True])
def test_lost_publication_response(tmp_path, rest_client, published):
    conn, incoming = _group(tmp_path, rest_client)
    tables = _tables(conn)
    before = {name: recovery._latest(table).id for name, table in tables.items()}
    append = aggregate._append_arrow

    def interrupt(*args, **kwargs):
        if published:
            append(*args, **kwargs)
        raise TimeoutError("lost response")

    with patch.object(aggregate, "_append_arrow", interrupt), pytest.raises(TimeoutError):
        conn.append_to_lerobot("robot", incoming)

    def marker(table):
        props = recovery._latest(table).properties
        assert [k for k in props if k.startswith("paimon.lerobot.append")] == ["paimon.lerobot.append"]
        return recovery._state(table.latest_snapshot())

    state = marker(tables["datasets"])
    assert state["status"] == ("published" if published else "pending")
    for name in ("frames", "episodes"):
        assert marker(tables[name]) == {"status": "written", "id": state["id"],
                                        "step": 3 if name == "frames" else 1}
    if not published:
        for name in ("frames", "episodes"):
            table = tables[name]
            table.file_io.delete(table.snapshot_manager().get_snapshot_path(before[name]), recursive=False)
    else:
        recorded = state["snapshots"]
        for name in ("frames", "episodes"):
            assert recorded[name] == recovery._identity(recovery._latest(tables[name]))
    aggregate._recover_incomplete_append(conn, "robot")
    if not published:
        assert not recovery._state(recovery._latest(tables["datasets"]))
        for name in ("frames", "episodes"):
            assert marker(tables[name]) == {"status": "restored", "id": state["id"]}
    assert rows(conn, "robot_frames").num_rows == (12 if published else 5)
    assert rows(conn, "robot_episodes").num_rows == (4 if published else 2)
    assert rows(conn, "robot_datasets").num_rows == (2 if published else 1)
    for table in tables.values():
        assert not table.list_tags()
    conn.append_to_lerobot("robot", incoming)


@pytest.mark.parametrize("legacy", [True, False])
def test_retry_after_second_rollback_fails(tmp_path, rest_client, legacy):
    conn, incoming = _group(tmp_path, rest_client)
    tables = _tables(conn)
    with patch.object(aggregate, "_append_arrow", side_effect=TimeoutError()), pytest.raises(TimeoutError):
        conn.append_to_lerobot("robot", incoming)
    if legacy:
        # Model an old writer with no pending marker or tags.
        recovery._cleanup(conn.catalog, tables, recovery.pending(recovery._latest(tables["datasets"])))
        recovery._record(tables["datasets"], {}, recovery._latest(tables["datasets"]))
    cls = type(tables["episodes"])
    rollback = cls.rollback_to

    def fail_second(table, target):
        if table.identifier == tables["episodes"].identifier:
            raise TimeoutError("second rollback")
        return rollback(table, target)

    with patch.object(cls, "rollback_to", fail_second), pytest.raises(TimeoutError, match="second rollback"):
        aggregate._recover_incomplete_append(conn, "robot")
    assert rows(conn, "robot_frames").num_rows == 5
    assert rows(conn, "robot_episodes").num_rows == 4
    conn = MultimodalConnection(rest_client.catalog_loader().load())
    conn.append_to_lerobot("robot", incoming)
    assert rows(conn, "robot_episodes").num_rows == 4
    assert rows(conn, "robot_frames").num_rows == 12


@pytest.mark.python_only
@pytest.mark.parametrize("component", ["frames", "episodes", "index", "datasets"])
@pytest.mark.parametrize("wins", [True, False])
def test_delayed_rest_commit(tmp_path, rest_client, component, wins):
    from pypaimon.schema.schema_change import SchemaChange

    conn, incoming = _group(tmp_path, rest_client)
    name = conn._identifier("robot_" + ("frames" if component == "index" else component))
    conn.catalog.alter_table(name, [SchemaChange.set_option("commit.max-retries", "0")])
    original = type(conn.catalog).commit_snapshot
    delayed = []

    def defer(catalog, *args):
        identifier, _, _, snapshot, _ = args
        is_index = recovery._state(snapshot).get("status") == "written" and not snapshot.delta_record_count
        if identifier.get_full_name() == name and (is_index if component == "index" else snapshot.delta_record_count):
            delayed.append((catalog, *args))
            raise TimeoutError("lost commit response")
        if wins and delayed and recovery.pending(snapshot):
            if component != "datasets" or snapshot.id == delayed[0][4].id:
                assert original(*delayed[0])
        return original(catalog, *args)

    with patch.object(type(conn.catalog), "commit_snapshot", defer):
        with pytest.raises(RuntimeError, match="Commit failed"):
            conn.append_to_lerobot("robot", incoming)
        assert len(delayed) == 1
        if component == "datasets" and wins:
            conn.catalog.alter_table(name, [SchemaChange.set_option("commit.max-retries", "1")])
            with pytest.raises(RuntimeError, match="committed during recovery"):
                conn.append_to_lerobot("robot", incoming)
        else:
            aggregate._recover_incomplete_append(conn, "robot")
    # Even a duplicate request against a restored UUID must lose.
    assert not original(*delayed[0])
    published = wins and component == "datasets"
    assert rows(conn, "robot_frames").num_rows == (12 if published else 5)
    assert rows(conn, "robot_episodes").num_rows == (4 if published else 2)
    assert rows(conn, "robot_datasets").num_rows == (2 if published else 1)
    if not published:
        conn.append_to_lerobot("robot", incoming)
    assert rows(conn, "robot_frames").num_rows == 12


def test_old_user_tags_and_expired_publication(tmp_path, rest_client):
    conn, incoming = _group(tmp_path, rest_client)
    tables = _tables(conn)
    old = "__paimon_lerobot_append_dataset_v1"
    tables["datasets"].create_tag(old)
    shared = "__paimon_lerobot_append_published_v1"
    snapshots = conn.create_lerobot_tag("robot", shared)
    conn.append_to_lerobot("robot", incoming)
    table = tables["datasets"]
    published = recovery._latest(table)
    recovery._record(table, {}, recovery._latest(table))
    table.file_io.delete(table.snapshot_manager().get_snapshot_path(published.id), recursive=False)
    assert aggregate._recover_incomplete_append(conn, "robot") == []
    conn.append_to_lerobot("robot", incoming)
    for name, table in tables.items():
        assert table.tag_manager().get(shared).id == snapshots[name]
    assert tables["datasets"].tag_manager().get(old).id == snapshots["datasets"]


@pytest.mark.parametrize("independent", ["tag", "commit"])
def test_recovery_preserves_independent_changes(tmp_path, rest_client, independent):
    conn, incoming = _group(tmp_path, rest_client)
    with patch.object(aggregate, "_append_arrow", side_effect=TimeoutError()), pytest.raises(TimeoutError):
        conn.append_to_lerobot("robot", incoming)
    table = _tables(conn)["episodes"]
    if independent == "tag":
        table.create_tag("user")
    else:
        recovery._record(table, {}, recovery._latest(table))
    with pytest.raises(RuntimeError, match="tagged|independent"):
        conn.append_to_lerobot("robot", incoming)
    with pytest.raises(RuntimeError, match="tagged|independent"):
        aggregate._recover_incomplete_append(conn, "robot")
    assert rows(conn, "robot_frames").num_rows == 12
    assert rows(conn, "robot_episodes").num_rows == 4
    if independent == "tag":
        assert "user" in table.list_tags()


@pytest.mark.parametrize("failed_pin", [1, 2])
def test_partial_tag_creation(tmp_path, rest_client, failed_pin):
    conn, incoming = _group(tmp_path, rest_client)
    create = recovery._create_tag
    calls = []

    def interrupt(*args):
        calls.append(args)
        if len(calls) == failed_pin:
            raise TimeoutError("pin failed")
        return create(*args)

    with patch.object(recovery, "_create_tag", interrupt), pytest.raises(TimeoutError, match="pin failed"):
        conn.append_to_lerobot("robot", incoming)
    conn.append_to_lerobot("robot", incoming)
    assert not any(table.list_tags() for table in _tables(conn).values())
    assert rows(conn, "robot_frames").num_rows == 12


@pytest.mark.python_only
@pytest.mark.parametrize("committed", [False, True])
def test_failed_recovery_fence_keeps_data(tmp_path, rest_client, committed):
    from pypaimon.schema.schema_change import SchemaChange

    conn, incoming = _group(tmp_path, rest_client)
    conn.catalog.alter_table(conn._identifier("robot_datasets"), [
        SchemaChange.set_option("commit.max-retries", "0")])
    with patch.object(aggregate, "_append_arrow", side_effect=TimeoutError()), pytest.raises(TimeoutError):
        conn.append_to_lerobot("robot", incoming)
    original = type(conn.catalog).commit_snapshot

    def fail(catalog, *args):
        if committed:
            assert original(catalog, *args)
        raise TimeoutError("lost recovery response")

    with patch.object(type(conn.catalog), "commit_snapshot", fail), pytest.raises(RuntimeError, match="Commit failed"):
        aggregate._recover_incomplete_append(conn, "robot")
    assert rows(conn, "robot_frames").num_rows == 12
    assert rows(conn, "robot_episodes").num_rows == 4
    assert aggregate._recover_incomplete_append(conn, "robot") == ["frames", "episodes"]
    assert rows(conn, "robot_frames").num_rows == 5
    assert rows(conn, "robot_episodes").num_rows == 2


@pytest.mark.parametrize("expired", [(1,), (2,), (1, 2)])
def test_recover_after_intermediate_frames_expire(tmp_path, rest_client, expired):
    conn, incoming = _group(tmp_path, rest_client)
    frames = _tables(conn)["frames"]
    base = recovery._latest(frames).id
    with patch.object(aggregate, "_append_arrow", side_effect=TimeoutError()), pytest.raises(TimeoutError):
        conn.append_to_lerobot("robot", incoming)
    assert recovery._latest(frames).id == base + 3
    for offset in expired:
        frames.file_io.delete(frames.snapshot_manager().get_snapshot_path(base + offset), recursive=False)
    conn.append_to_lerobot("robot", incoming)
    assert rows(conn, "robot_episodes").num_rows == 4
    assert rows(conn, "robot_datasets").num_rows == 2
    assert rows(conn, "robot_frames").num_rows == 12


def test_preserve_legacy_frames_only(tmp_path, rest_client):
    conn, incoming = _group(tmp_path, rest_client)
    commit_messages = aggregate._commit_messages
    calls = []

    def stop_before_episodes(commit, messages):
        if calls:
            raise TimeoutError("before Episodes")
        calls.append(commit_messages(commit, messages))
        return calls[0]

    with patch.object(recovery, "begin", return_value=None), \
            patch.object(recovery, "commit_properties", return_value=None), \
            patch.object(aggregate, "_commit_messages", stop_before_episodes), \
            pytest.raises(TimeoutError, match="before Episodes"):
        conn.append_to_lerobot("robot", incoming)
    tables = _tables(conn)
    before = {name: recovery._identity(recovery._latest(table)) for name, table in tables.items()}
    with pytest.raises(ValueError, match="incomplete frames"):
        conn.append_to_lerobot("robot", incoming)
    with pytest.raises(RuntimeError, match="original PyPaimon version"):
        aggregate._recover_incomplete_append(conn, "robot")
    assert rows(conn, "robot_frames").num_rows == 12
    assert rows(conn, "robot_episodes").num_rows == 2
    assert before == {name: recovery._identity(recovery._latest(table)) for name, table in tables.items()}
    assert not any(table.list_tags() for table in tables.values())


def test_expired_independent_commit_blocks_rollback(tmp_path, rest_client):
    conn, incoming = _group(tmp_path, rest_client)
    tables = _tables(conn)
    frames = tables["frames"]
    with patch.object(aggregate, "_append_arrow", side_effect=TimeoutError()), pytest.raises(TimeoutError):
        conn.append_to_lerobot("robot", incoming)
    state = recovery.pending(recovery._latest(tables["datasets"]))
    frames.rollback_to(state["base"]["frames"][0] + 1)
    recovery._record(frames, {}, recovery._latest(frames))
    independent = recovery._latest(frames)
    recovery._record(frames, recovery._written(state, 2), independent)
    frames.file_io.delete(frames.snapshot_manager().get_snapshot_path(independent.id), recursive=False)
    with pytest.raises(RuntimeError, match="independent frames"):
        aggregate._recover_incomplete_append(conn, "robot")
    assert rows(conn, "robot_frames").num_rows == 12
    assert rows(conn, "robot_episodes").num_rows == 4


@pytest.mark.parametrize("expired", [False, True])
def test_pending_without_commit_steps_requires_full_history(tmp_path, rest_client, expired):
    conn, incoming = _group(tmp_path, rest_client)
    frames = _tables(conn)["frames"]
    base = recovery._latest(frames).id

    def old_properties(state, *args):
        return recovery._properties({"status": "written", "id": state["id"]})

    with patch.object(recovery, "commit_properties", old_properties), \
            patch.object(recovery, "publication", side_effect=TimeoutError()), pytest.raises(TimeoutError):
        conn.append_to_lerobot("robot", incoming)
    if expired:
        frames.file_io.delete(frames.snapshot_manager().get_snapshot_path(base + 1), recursive=False)
        with pytest.raises(RuntimeError, match="independent frames"):
            aggregate._recover_incomplete_append(conn, "robot")
        assert rows(conn, "robot_frames").num_rows == 12
    else:
        assert aggregate._recover_incomplete_append(conn, "robot") == ["frames", "episodes"]
        assert rows(conn, "robot_frames").num_rows == 5


def test_append_recovers_pending_only_on_write(tmp_path, rest_client):
    conn, incoming = _group(tmp_path, rest_client)
    with patch.object(aggregate, "_append_arrow", side_effect=TimeoutError()), pytest.raises(TimeoutError):
        conn.append_to_lerobot("robot", incoming)
    tables = _tables(conn)
    before = {name: recovery._identity(table.latest_snapshot()) for name, table in tables.items()}
    with pytest.raises(RuntimeError, match="pending"):
        conn.append_to_lerobot("robot", incoming, dry_run=True)
    assert before == {name: recovery._identity(table.latest_snapshot()) for name, table in tables.items()}

    conn.append_to_lerobot("robot", source(tmp_path / "other", frames=9))
    assert rows(conn, "robot_frames").num_rows == 14
    assert rows(conn, "robot_episodes").num_rows == 4
    assert rows(conn, "robot_datasets").num_rows == 2
    assert not any(table.list_tags() for table in tables.values())
