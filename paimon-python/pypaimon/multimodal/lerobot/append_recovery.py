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

PENDING = "paimon.lerobot.append.pending"
_PUBLICATION = "paimon.lerobot.append.published"
_OWNER = "paimon.lerobot.append.id"
_FENCED = "paimon.lerobot.append.restored"
_COMPONENTS = ("frames", "episodes")


def _identity(snapshot):
    if not snapshot or not snapshot.uuid:
        raise RuntimeError("LeRobot append requires a retained snapshot with a UUID.")
    return [snapshot.id, snapshot.uuid]


def _latest(table):
    return table.snapshot_manager().get_latest_snapshot()


def _property(table, key):
    latest = _latest(table)
    value = (latest.properties or {}).get(key) if latest else None
    return json.loads(value) if value else None


def pending(datasets):
    return _property(datasets, PENDING)


def _tag(state):
    return "__paimon_lerobot_" + str(uuid.UUID(state["id"]))


def _record(table, properties, expected):
    from pypaimon.snapshot.snapshot import BATCH_COMMIT_IDENTIFIER
    from pypaimon.write.backend_dispatch import python_commit

    # Recheck on every attempt so a retry cannot overwrite a late publication.
    def check_base(latest):
        if _identity(latest) != _identity(expected):
            raise RuntimeError("LeRobot snapshot changed during recovery.")
        return []

    with closing(table.new_batch_write_builder().new_commit()) as commit:
        python_commit(commit).file_store_commit._try_commit(
            commit_kind="APPEND", commit_identifier=BATCH_COMMIT_IDENTIFIER,
            commit_entries_plan=check_base, allow_empty_commit=True, snapshot_properties=properties)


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
    state = _property(components["datasets"], _PUBLICATION)
    if state:
        _cleanup(catalog, components, state)


def begin(catalog, components, ranges):
    cleanup_published(catalog, components)
    snapshots = {name: _latest(components[name]) for name in _COMPONENTS}
    state = {"id": str(uuid.uuid4()), "base": {k: _identity(v) for k, v in snapshots.items()}}
    if snapshots["frames"].next_row_id != ranges[-1][4] or snapshots["episodes"].next_row_id != ranges[-1][2]:
        raise RuntimeError("LeRobot components changed during preparation.")
    _record(components["datasets"], {PENDING: json.dumps(state)}, _latest(components["datasets"]))
    _pin(catalog, components, state)
    return state


def commit_properties(state):
    return {_OWNER: state["id"]}


def publication(catalog, components, state, plans, frames_snapshot, episodes_snapshot):
    if pending(components["datasets"]) != state:
        raise RuntimeError("LeRobot Dataset changed during append.")
    result = {}
    for name, committed, field in (("frames", frames_snapshot, "total_frames"),
                                   ("episodes", episodes_snapshot, "total_episodes")):
        table = components[name]
        base = _tag_snapshot(catalog, table.identifier, _tag(state))
        latest = _latest(table)
        if (_identity(base) != state["base"][name] or committed != base.id + 1
                or latest.id != committed + (2 if name == "frames" else 0)
                or latest.next_row_id != base.next_row_id + sum(plan["info"][field] for plan in plans)
                or (latest.properties or {}).get(_OWNER) != state["id"]):
            raise RuntimeError("LeRobot %s commit does not match the planned append." % name)
        result[name] = _identity(latest)
    return {_PUBLICATION: json.dumps(dict(state, snapshots=result))}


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


def restore(catalog, components, current):
    datasets = components["datasets"]
    state = json.loads(current.properties[PENDING])
    # Compete for the same snapshot as a delayed Dataset commit.
    try:
        _record(datasets, current.properties, current)
    except Exception:
        if pending(datasets) == state:
            raise
        return _check_publication(catalog, components, state)
    # Validate both targets before changing either table. A retry can skip a completed rollback.
    targets = {}
    for name in _COMPONENTS:
        table = components[name]
        latest = _latest(table)
        if (latest.properties or {}).get(_FENCED) == state["id"] or _identity(latest) == state["base"][name]:
            continue
        if "legacy" in state:
            owned = _identity(latest) == state["legacy"][name]
        else:
            base_id = state["base"][name][0]
            manager = table.snapshot_manager()
            owned = latest.id > base_id and all(
                snapshot and (snapshot.properties or {}).get(_OWNER) == state["id"]
                for snapshot in (manager.get_snapshot_by_id(i) for i in range(base_id + 1, latest.id + 1)))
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
        if (latest.properties or {}).get(_FENCED) == state["id"]:
            continue
        if _identity(latest) != state["base"][name]:
            raise RuntimeError("LeRobot %s changed during recovery. Retry recovery." % name)
        # Rollback restores the old UUID. Advance it before admitting another append.
        _record(table, {_FENCED: state["id"]}, latest)
    _cleanup(catalog, components, state)
    _record(datasets, {}, _latest(datasets))
    return list(targets)


def _check_publication(catalog, components, state):
    published = _property(components["datasets"], _PUBLICATION)
    if not published or published["id"] != state["id"]:
        raise RuntimeError("LeRobot Dataset changed during recovery.")
    _cleanup(catalog, components, published)
    return []


def restore_legacy(catalog, components, sources, ranges, current):
    state = {"id": str(uuid.uuid4()), "base": _legacy_targets(catalog, components, sources, ranges),
             "legacy": {name: _identity(_latest(components[name])) for name in _COMPONENTS}}
    _record(components["datasets"], {PENDING: json.dumps(state)}, current)
    _pin(catalog, components, state)
    return restore(catalog, components, _latest(components["datasets"]))


def _legacy_targets(catalog, components, sources, ranges):
    """Validate an interrupted pre-tag Dataset append before rolling back either table."""
    from collections import Counter

    datasets = components["datasets"].snapshot_manager().get_latest_snapshot()
    if _PUBLICATION in (datasets.properties or {}):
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
