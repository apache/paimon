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

"""Recover serialized LeRobot appends using Dataset snapshot properties and temporary tags."""

import json
import uuid
from contextlib import closing

from pypaimon.multimodal.lerobot.metadata import _create_tag, _tag_snapshot

_APPEND = "paimon.lerobot.append"
_COMPONENTS = ("frames", "episodes")


def _identity(snapshot):
    if not snapshot or not snapshot.uuid:
        raise RuntimeError("LeRobot append requires a retained snapshot with a UUID.")
    return [snapshot.id, snapshot.uuid]


def _latest(table):
    return table.latest_snapshot()


def _properties(state):
    return {_APPEND: json.dumps(state)}


def _state(snapshot):
    props = (snapshot.properties or {}) if snapshot else {}
    if _APPEND not in props:
        return {}
    state = json.loads(props[_APPEND])
    # An empty commit prepared against a stale snapshot cannot authorize rollback.
    if state.pop("snapshot", snapshot.id) != snapshot.id:
        raise RuntimeError("LeRobot snapshot changed during recovery. Check Dataset IDs before retrying.")
    if state["status"] not in ("pending", "published", "written", "restored") or not state["id"]:
        raise RuntimeError("Invalid LeRobot append state.")
    return state


def pending(snapshot):
    state = _state(snapshot)
    return state if state.get("status") == "pending" else None


def _tag(state):
    return "__paimon_lerobot_" + str(uuid.UUID(state["id"]))


def _record(table, state, expected):
    from pypaimon.multimodal.lerobot.loader import _commit_messages

    target = table.copy({"snapshot.ignore-empty-commit": "false", "commit.max-retries": "0"})
    if _identity(_latest(target)) != _identity(expected):
        raise RuntimeError("LeRobot snapshot changed during recovery.")
    properties = _properties(dict(state, snapshot=expected.id + 1)) if state else {}
    with closing(target.new_batch_write_builder().new_commit()) as commit:
        recorded = _commit_messages(commit, [], snapshot_properties=properties)
    if recorded != expected.id + 1:
        raise RuntimeError("LeRobot snapshot changed during recovery.")


def _pin(catalog, components, state):
    for name in _COMPONENTS:
        _create_tag(catalog, components[name].identifier, _tag(state), state["base"][name][0])


def _cleanup(catalog, components, state):
    for name in _COMPONENTS:
        table = components[name]
        tag = _tag_snapshot(catalog, table.identifier, _tag(state))
        if tag is not None and _identity(tag) == state["base"][name]:
            catalog.delete_tag(table.identifier, _tag(state))


def cleanup_published(catalog, components):
    state = _state(_latest(components["datasets"]))
    if state.get("status") == "published":
        _cleanup(catalog, components, state)


def begin(catalog, components, ranges):
    cleanup_published(catalog, components)
    snapshots = {name: _latest(components[name]) for name in _COMPONENTS}
    state = {"status": "pending", "id": str(uuid.uuid4()),
             "base": {k: _identity(v) for k, v in snapshots.items()}}
    if snapshots["frames"].next_row_id != ranges[-1][4] or snapshots["episodes"].next_row_id != ranges[-1][2]:
        raise RuntimeError("LeRobot components changed during preparation.")
    _record(components["datasets"], state, _latest(components["datasets"]))
    _pin(catalog, components, state)
    return state


def _written(state, step):
    return {"status": "written", "id": state["id"], "step": step}


def commit_properties(state, step=1):
    return _properties(_written(state, step))


def _owns_write(table, name, state, latest):
    base_id = state["base"][name][0]
    step = latest.id - base_id
    if not 1 <= step <= (3 if name == "frames" else 1):
        return False
    # Each commit advances the snapshot ID by one. An intervening write shifts
    # the step even if the intermediate snapshots have expired.
    marker = _state(latest)
    if "step" in marker:
        return marker == _written(state, step)
    # Older markers require an uninterrupted history to establish ownership.
    if marker != {"status": "written", "id": state["id"]}:
        return False
    manager = table.snapshot_manager()
    return all(_state(manager.get_snapshot_by_id(i)) == marker for i in range(base_id + 1, latest.id))


def publication(catalog, components, state, plans, frames_snapshot, episodes_snapshot):
    if pending(_latest(components["datasets"])) != state:
        raise RuntimeError("LeRobot Dataset changed during append.")
    result = {}
    for name, committed, field in (("frames", frames_snapshot, "total_frames"),
                                   ("episodes", episodes_snapshot, "total_episodes")):
        table = components[name]
        base = _tag_snapshot(catalog, table.identifier, _tag(state))
        latest = _latest(table)
        step = 3 if name == "frames" else 1
        if (_identity(base) != state["base"][name] or committed != base.id + 1
                or latest.id != base.id + step
                or latest.next_row_id != base.next_row_id + sum(plan["info"][field] for plan in plans)
                or _state(latest) != _written(state, step)):
            raise RuntimeError("LeRobot %s commit does not match the planned append." % name)
        result[name] = _identity(latest)
    return _properties(dict(state, status="published", snapshots=result))


def _check_rollback(catalog, table, base_id):
    token = None
    while True:
        page = catalog.list_tags_paged(table.identifier, page_token=token)
        for name in page.elements:
            tag = _tag_snapshot(catalog, table.identifier, name)
            if tag and tag.id > base_id:
                raise RuntimeError("Cannot roll back a tagged LeRobot snapshot.")
        token = page.next_page_token
        if not token:
            return


def restore(catalog, components, current, *, before_append=False):
    datasets = components["datasets"]
    state = pending(current)
    if not state:
        raise RuntimeError("Missing pending LeRobot append.")
    # Compete for the same snapshot as a delayed Dataset commit.
    try:
        _record(datasets, state, current)
    except Exception:
        if pending(_latest(datasets)) == state:
            raise
        _check_publication(catalog, components, state)
        if before_append:
            raise RuntimeError("The previous LeRobot append committed during recovery. "
                               "Check Dataset IDs before retrying.") from None
        return []
    # Validate both targets before changing either table. A retry can skip a completed rollback.
    targets = {}
    restored = {"status": "restored", "id": state["id"]}
    for name in _COMPONENTS:
        table = components[name]
        latest = _latest(table)
        if _state(latest) == restored or _identity(latest) == state["base"][name]:
            continue
        if "legacy" in state:
            owned = _identity(latest) == state["legacy"][name]
        else:
            owned = _owns_write(table, name, state, latest)
        if not owned:
            raise RuntimeError("LeRobot recovery stopped at an independent %s write." % name)
        tag = _tag_snapshot(catalog, table.identifier, _tag(state))
        if tag is None and "legacy" in state:
            tag = table.snapshot_manager().get_snapshot_by_id(state["base"][name][0])
            if _identity(tag) == state["base"][name]:
                _create_tag(catalog, table.identifier, _tag(state), tag.id)
        if _identity(tag) != state["base"][name]:
            raise RuntimeError("LeRobot recovery tag changed for %s." % name)
        _check_rollback(catalog, table, tag.id)
        targets[name] = table
    for name in _COMPONENTS:
        table = components[name]
        if name in targets:
            table.rollback_to(_tag(state))
        latest = _latest(table)
        if _state(latest) == restored:
            continue
        if _identity(latest) != state["base"][name]:
            raise RuntimeError("LeRobot %s changed during recovery. Retry recovery." % name)
        # Rollback restores the old UUID. Advance it before admitting another append.
        _record(table, restored, latest)
    _cleanup(catalog, components, state)
    _record(datasets, {}, _latest(datasets))
    return list(targets)


def _check_publication(catalog, components, state):
    published = _state(_latest(components["datasets"]))
    if published.get("status") != "published" or published["id"] != state["id"]:
        raise RuntimeError("LeRobot Dataset changed during recovery.")
    _cleanup(catalog, components, published)


def restore_legacy(catalog, components, sources, ranges, current):
    state = {"status": "pending", "id": str(uuid.uuid4()),
             "base": _legacy_targets(catalog, components, sources, ranges),
             "legacy": {name: _identity(_latest(components[name])) for name in _COMPONENTS}}
    _record(components["datasets"], state, current)
    _pin(catalog, components, state)
    return restore(catalog, components, _latest(components["datasets"]))


def _legacy_targets(catalog, components, sources, ranges):
    """Validate an interrupted pre-tag Dataset append before rolling back either table."""
    from collections import Counter

    datasets = components["datasets"].latest_snapshot()
    if _state(datasets).get("status") == "published":
        raise RuntimeError("LeRobot append is missing snapshot tags after a tagged publication.")
    targets = {}
    additions = {}
    episode_lengths = Counter()
    for name, start, end in (("frames", 3, 4), ("episodes", 1, 2)):
        table = components[name]
        manager = table.snapshot_manager()
        expected = ranges[-1][end]
        latest = manager.get_latest_snapshot()
        snapshot = latest
        while snapshot and snapshot.next_row_id > expected and snapshot.id > 1:
            if snapshot.commit_kind != "APPEND" or snapshot.delta_record_count < 0:
                raise RuntimeError("Cannot recover independent LeRobot writes.")
            snapshot = manager.get_snapshot_by_id(snapshot.id - 1)
        if snapshot is None or snapshot.next_row_id != expected or snapshot.id == latest.id:
            raise RuntimeError("Missing matching legacy LeRobot append boundary.")
        _check_rollback(catalog, table, snapshot.id)
        targets[name] = _identity(snapshot)
        counts = Counter()
        columns = ["dataset_id", "length"] if name == "episodes" else ["dataset_id"]
        builder = table.new_read_builder().with_projection(columns)
        with builder.new_read()._to_managed_arrow_batch_reader(builder.new_scan().plan().splits()) as batches:
            for batch in batches:
                ids = batch["dataset_id"].to_pylist()
                counts.update(ids)
                if name == "episodes":
                    for key, length in zip(ids, batch["length"].to_pylist()):
                        if key and key > sources[-1]["id"]:
                            episode_lengths[key] += length
        for source, span in zip(sources, ranges):
            if counts.pop(source["id"], None) != span[end] - span[start]:
                raise RuntimeError("Cannot recover changed LeRobot Dataset rows.")
        if not counts or any(not key or key <= sources[-1]["id"] for key in counts):
            raise RuntimeError("Cannot identify unpublished LeRobot Datasets.")
        additions[name] = counts
    if (additions["frames"].keys() != additions["episodes"].keys()
            or additions["frames"] != episode_lengths):
        raise RuntimeError("Unpublished LeRobot Dataset IDs or lengths differ across components.")
    return targets
