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

"""Merge source coordinates at the write boundary of a new table group."""

import copy
import json
import secrets
import time
import uuid
from decimal import Decimal
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager, nullcontext
from functools import partial

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.identifier import Identifier
from pypaimon.common.json_util import JSON
from pypaimon.data.generic_variant import GenericVariant
from pypaimon.globalindex.index_types import BITMAP_IDENTIFIER, BTREE_IDENTIFIER
from pypaimon.multimodal.arrow_utils import strict_arrow_table
from pypaimon.multimodal.lerobot.loader import (
    _commit_messages, _prepare_dataset, _video_fps,
)
from pypaimon.multimodal.lerobot.metadata import (
    _EPISODE_CONTROL_COLUMNS, _TABLE_SUFFIXES, _MissingEpisodeTasks, _append_arrow,
    _commit_metadata, _companion_identifier, _companion_table_identifiers,
    _create_tag, _delete_tag, _tag_snapshot,
    _dataset_fps, _episode_task_indices, _episode_task_names, _initial_import_table, _json_value,
    _load_dataset_metadata, _plan_metadata_tables, _prepare_metadata_tables,
    _repair_task_metadata, _source_episode_tables, _tag_snapshot_id, _validated_episode_tables,
)
from pypaimon.multimodal.lerobot.schema import (
    _V3_REQUIRED_FEATURE_DTYPES, _merge_schemas, _plan_schema_evolution,
    _require_v3, _schema_from_info, _validate_frame_widening,
    _validate_v3_required_features, _video_feature_names,
)
from pypaimon.multimodal.lerobot.source import (
    _close_quietly, _import_lerobot_dataset, _load_hub_metadata,
    _open_resolved_dataset, _pandas_index_column, _resolved_source,
    _validate_info_paths,
)
from pypaimon.multimodal.lerobot.text_fields import _read_text_fields, _text_fields_schema
from pypaimon.multimodal.source_utils import _validate_source_kerberos
from pypaimon.multimodal.table import _target_schema
from pypaimon.schema.schema_change import UpdateColumnType


_CONTROLS = ("index", "episode_index", "task_index", "subtask_index")
_MAX_PREFLIGHT_WORKERS = 8
_STATS = ("min", "max", "mean", "std", "count")
_ENCODER_KEYS = {
    "video.codec", "video.pix_fmt", "video.gop_size", "video.crf",
    "video.encoder", "video.extra_options", "video.video_backend",
    "video.has_audio", "has_audio", "video.bit_rate",
}
# These properties describe source storage or are rebuilt for the merged dataset.
_REBUILT_INFO = {
    "total_frames", "total_episodes", "total_tasks", "total_subtasks", "total_videos",
    "total_chunks", "splits", "data_path", "video_path", "chunks_size",
    "data_files_size_in_mb", "video_files_size_in_mb", "features",
}
_DATASET_ID_COLUMN = "dataset_id"
_INITIAL_APPEND_PROPERTY = "pypaimon.lerobot.initial-append"
_READ_CONTROL_STATS_COLUMN = "__paimon_lerobot_read_control_stats"
_READ_CONTROL_STATS_DESCRIPTION = "pypaimon.lerobot.read-control-stats"
_EPISODE_VARIANT_GROUPS = ("meta", "data", "videos", "stats")
_EPISODE_EXTRA_VARIANT_GROUP_DESCRIPTION = "pypaimon.lerobot.episode-variant-group"
_VARIANT_TYPE = pa.struct([
    pa.field("value", pa.binary(), nullable=False),
    pa.field("metadata", pa.binary(), nullable=False),
])
_SOURCE_TASKS_TYPE = pa.list_(pa.struct([
    pa.field("task_index", pa.int64(), nullable=False),
    pa.field("task", pa.string(), nullable=False),
]))
_SOURCE_SUBTASKS_TYPE = pa.list_(pa.struct([
    pa.field("subtask_index", pa.int64(), nullable=False),
    pa.field("subtask", pa.string(), nullable=False),
]))
_DATASETS_SCHEMA = pa.schema([
    pa.field("id", pa.string(), nullable=False),
    pa.field("name", pa.string()),
    pa.field("info", pa.string(), nullable=False),
    pa.field("tasks", _SOURCE_TASKS_TYPE, nullable=False),
    pa.field("subtasks", _SOURCE_SUBTASKS_TYPE),
    pa.field("stats", pa.string()),
    pa.field(_READ_CONTROL_STATS_COLUMN, pa.string(),
             metadata={b"description": _READ_CONTROL_STATS_DESCRIPTION.encode("utf-8")}),
])


def _next_dataset_uuid(previous=None):
    """Generate a UUIDv7 after the last source, preserving serial append order."""
    timestamp_ms = time.time_ns() // 1_000_000
    if previous is not None:
        timestamp_ms = max(timestamp_ms, (uuid.UUID(previous).int >> 80) + 1)
    value = ((timestamp_ms << 80) | (7 << 76) |
             (secrets.randbits(12) << 64) | (2 << 62) | secrets.randbits(62))
    return str(uuid.UUID(int=value))


def _recover_dataset_append(connection, table_name):
    """Restore component snapshots to the Dataset table's committed counts."""
    from pypaimon.multimodal.lerobot.dataset import (
        _read_arrow, _source_dataset_ranges,
    )

    frames = _resolve_import_target(connection, table_name, append=True).raw_table
    identifiers = _companion_table_identifiers(frames)
    datasets = connection.catalog.get_table(identifiers["datasets"])
    episodes = connection.catalog.get_table(identifiers["episodes"])
    source_rows = _read_arrow(datasets, ["id", "info"]).sort_by("id").to_pylist()
    if not source_rows:
        rollbacks = _initial_append_rollbacks(frames, episodes, datasets)
        if not rollbacks:
            return []
        marker = rollbacks[0][1].latest_snapshot().properties[_INITIAL_APPEND_PROPERTY]
        # Advance the Dataset UUID before rolling back components: a timed-out
        # REST request may still publish against the previous empty snapshot.
        fence = datasets.copy({"snapshot.ignore-empty-commit": "false"})
        with closing(fence.new_batch_write_builder().new_commit()) as commit:
            _commit_messages(commit, [], snapshot_properties={_INITIAL_APPEND_PROPERTY: marker})
        source_rows = _read_arrow(datasets, ["id", "info"]).sort_by("id").to_pylist()
        if not source_rows:
            rollbacks = _initial_append_rollbacks(frames, episodes, datasets)
            for _, table, snapshot_id in rollbacks:
                table.rollback_to(snapshot_id)
            return [name for name, _, _ in rollbacks]
    ranges = _source_dataset_ranges(source_rows)
    expected = {"frames": ranges[-1][4], "episodes": ranges[-1][2]}
    restored = []
    for name, table in (("frames", frames), ("episodes", episodes)):
        latest = table.latest_snapshot()
        if (latest.next_row_id if latest is not None else 0) == expected[name]:
            continue
        if latest is None or latest.next_row_id < expected[name]:
            raise RuntimeError(
                "LeRobot %s has fewer rows than Dataset metadata; rollback "
                "cannot restore the group." % name)
        previous = next((snapshot for snapshot in reversed(table.snapshot_manager().list_snapshots())
                         if snapshot.next_row_id == expected[name]), None)
        if previous is None:
            raise RuntimeError(
                "LeRobot %s has no retained snapshot with %d rows."
                % (name, expected[name]))
        table.rollback_to(previous.id)
        restored.append(name)
    return restored


def _initial_append_rollbacks(frames, episodes, datasets):
    components = [(name, table, table.latest_snapshot())
                  for name, table in (("frames", frames), ("episodes", episodes))]
    active = [snapshot for _, _, snapshot in components
              if snapshot is not None and snapshot.next_row_id != 0]
    if not active:
        return []
    marker = (active[0].properties or {}).get(_INITIAL_APPEND_PROPERTY)
    rollbacks = []
    try:
        boundary = json.loads(marker)
        if boundary["group"] != frames.location():
            raise ValueError("Different table group.")
        for name, table, latest in components + [
                ("datasets", datasets, datasets.latest_snapshot())]:
            recorded = boundary["snapshots"][name]
            baseline = table.snapshot(recorded["id"])
            if not baseline.uuid or baseline.uuid != recorded["uuid"] or baseline.next_row_id != 0 \
                    or latest is None or not latest.uuid or latest.id < baseline.id:
                raise ValueError("Missing empty snapshot.")
            for snapshot_id in range(baseline.id + 1, latest.id + 1):
                snapshot = table.snapshot(snapshot_id)
                if (snapshot.properties or {}).get(_INITIAL_APPEND_PROPERTY) != marker \
                        or (name == "datasets" and snapshot.next_row_id != 0):
                    raise ValueError("Independent or expired commit.")
            if name != "datasets" and latest.id != baseline.id:
                rollbacks.append((name, table, baseline.id))
    except (KeyError, TypeError, ValueError) as error:
        raise RuntimeError(
            "LeRobot cannot recover without a valid initial import boundary; "
            "independent writes and retained data must be inspected manually.") from error
    return rollbacks


@contextmanager
def _recover_failed_dataset_append(connection, table_name):
    try:
        yield
    except BaseException as error:
        try:
            _recover_incomplete_append(connection, table_name)
        except Exception as recovery_error:
            raise RuntimeError(
                "LeRobot append failed and automatic recovery failed: %s. "
                "Call recover_lerobot_append after resolving the cause."
                % recovery_error) from error
        raise


_LEGACY_APPEND_TAG = "__paimon_lerobot_append_pending"
_APPEND_TAG = "__paimon_lerobot_append_pending_v1"
_DATASET_APPEND_TAG = "__paimon_lerobot_append_dataset_v1"
_PUBLISHED_TAG = "__paimon_lerobot_append_published_v1"
_APPEND_SNAPSHOTS = "paimon.lerobot.append.snapshots"


def _append_components(connection, table_name):
    frames = _resolve_import_target(connection, table_name, append=True).raw_table
    identifiers = _companion_table_identifiers(frames)
    return {"frames": frames, **{name: connection.catalog.get_table(identifiers[name])
                                 for name in ("episodes", "datasets")}}


def _pending_tag(name):
    return _DATASET_APPEND_TAG if name == "datasets" else _APPEND_TAG


def _pending_append(connection, components):
    # Older clients could create group-wide tags with any of these names.
    if any(_tag_snapshot_id(connection.catalog, table.identifier, tag) is not None
           for name, table in components.items()
           for tag in ((_LEGACY_APPEND_TAG, _APPEND_TAG, _PUBLISHED_TAG) if name == "datasets"
                       else (_LEGACY_APPEND_TAG, _DATASET_APPEND_TAG))):
        raise RuntimeError("Legacy LeRobot append tag has unknown ownership; inspect it manually. "
                           "It will not be removed by recovery.")
    pinned = {name: _tag_snapshot_id(connection.catalog, table.identifier, _pending_tag(name))
              for name, table in components.items()}
    if pinned["datasets"] is None:
        if any(value is not None for value in pinned.values()):
            raise RuntimeError("LeRobot pending tag has unknown ownership; inspect it manually.")
        tagged = {name: _tag_snapshot_id(connection.catalog, components[name].identifier, _PUBLISHED_TAG)
                  for name in ("frames", "episodes")}
        if any(value is not None for value in tagged.values()):
            manager = components["datasets"].snapshot_manager()
            snapshot = manager.get_latest_snapshot()
            # Metadata-only commits can follow the last Dataset publication.
            while snapshot and _APPEND_SNAPSHOTS not in (snapshot.properties or {}):
                snapshot = manager.get_snapshot_by_id(snapshot.id - 1) if snapshot.id > 1 else None
            published = json.loads(snapshot.properties[_APPEND_SNAPSHOTS]) if snapshot else {}
            if any(value is not None and value != published.get(name) for name, value in tagged.items()):
                raise RuntimeError("LeRobot published tag has unknown ownership; inspect it manually.")
    return pinned


def _clear_append_tags(connection, components):
    # Remove the publication marker last. Any partial cleanup still blocks writes.
    for name in ("frames", "episodes", "datasets"):
        _delete_tag(connection.catalog, components[name].identifier, _pending_tag(name))


def _recover_legacy_append(components, sources, ranges):
    """Validate an interrupted pre-tag Dataset append before rolling back either table."""
    from collections import Counter

    datasets = components["datasets"].latest_snapshot()
    if _APPEND_SNAPSHOTS in (datasets.properties or {}):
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
        if any(table.get_tag(tag).id > snapshot.id for tag in table.list_tags()):
            raise RuntimeError("Cannot roll back a tagged LeRobot snapshot.")
        targets[name] = snapshot.id
        counts = Counter()
        columns = ["dataset_id", "length"] if name == "episodes" else ["dataset_id"]
        builder = table.new_read_builder().with_projection(columns)
        with builder.new_read().to_arrow_batch_reader(builder.new_scan().plan()) as batches:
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
    for name, target in targets.items():
        components[name].rollback_to(target)
    return list(targets)


def _recover_incomplete_append(connection, table_name, *, commits_resolved=False):
    """Recover pinned snapshots only after outstanding commits have been resolved."""
    components = _append_components(connection, table_name)
    pinned = _pending_append(connection, components)
    if not any(value is not None for value in pinned.values()):
        from pypaimon.multimodal.lerobot.dataset import _read_arrow, _source_dataset_ranges
        sources = _read_arrow(components["datasets"], ["id", "info"]).sort_by("id").to_pylist()
        if not sources:
            return _recover_dataset_append(connection, table_name)
        ranges = _source_dataset_ranges(sources)
        for name, expected in (("frames", ranges[-1][4]), ("episodes", ranges[-1][2])):
            latest = components[name].latest_snapshot()
            if latest is None or latest.next_row_id != expected:
                if commits_resolved:
                    return _recover_legacy_append(components, sources, ranges)
                raise RuntimeError("LeRobot recovery has no pinned %s snapshot; confirm commits_resolved first." % name)
        return []
    if not commits_resolved:
        raise RuntimeError("LeRobot append has an uncertain outcome. Stop writers and resolve outstanding "
                           "catalog commits before calling recover_lerobot_append(commits_resolved=True).")
    latest = components["datasets"].latest_snapshot()
    publication = json.loads((latest.properties or {}).get(_APPEND_SNAPSHOTS, "null"))
    if publication and publication["datasets"] == pinned["datasets"]:
        targets = publication
        target_tag = _PUBLISHED_TAG
    elif latest.id == pinned["datasets"]:
        targets = pinned
        target_tag = _APPEND_TAG
        if any(pinned[name] is None for name in ("frames", "episodes")):
            # No data writes start until all three tags exist.
            from pypaimon.multimodal.lerobot.dataset import _read_arrow, _source_dataset_ranges
            sources = _read_arrow(components["datasets"], ["id", "info"]).sort_by("id").to_pylist()
            ranges = _source_dataset_ranges(sources)
            for name, count in (("frames", ranges[-1][4]), ("episodes", ranges[-1][2])):
                current = components[name].latest_snapshot()
                if (current.next_row_id != count
                        or (pinned[name] is not None and current.id != pinned[name])):
                    raise RuntimeError("LeRobot component changed during partial pinning; recovery stopped.")
            _clear_append_tags(connection, components)
            return []
    else:
        raise RuntimeError("LeRobot Dataset publication does not match the pinned append; recovery stopped.")
    # Validate both identities before rolling back either component.
    targets_to_restore = {}
    for name in ("frames", "episodes"):
        if targets[name] is None:
            raise RuntimeError("LeRobot recovery is missing the pinned %s snapshot." % name)
        tagged = _tag_snapshot(connection.catalog, components[name].identifier, target_tag)
        if tagged is not None and tagged.id == targets[name]:
            targets_to_restore[name] = target_tag
        elif components[name].snapshot_manager().get_snapshot_by_id(targets[name]) is not None:
            targets_to_restore[name] = targets[name]
        else:
            raise RuntimeError("LeRobot recovery snapshot for %s has expired without its tag." % name)
    restored = []
    for name, target in targets_to_restore.items():
        table = components[name]
        latest = table.latest_snapshot()
        if latest is None or latest.id != targets[name]:
            table.rollback_to(target)
            restored.append(name)
    _clear_append_tags(connection, components)
    return restored


@contextmanager
def _recover_failed_append(connection, table_name):
    components = _append_components(connection, table_name)
    if any(value is not None for value in _pending_append(connection, components).values()):
        raise RuntimeError("LeRobot append is pending; resolve it with recover_lerobot_append before retrying.")
    pinned = {name: table.latest_snapshot().id
              for name, table in components.items()}
    # Pin the rollback boundary across process restarts.
    for name in ("datasets", "frames", "episodes"):
        _create_tag(connection.catalog, components[name].identifier, _pending_tag(name), pinned[name])
    # Pending tags now retain the previous publication, so its tags can be replaced.
    for name in ("frames", "episodes"):
        _delete_tag(connection.catalog, components[name].identifier, _PUBLISHED_TAG)
    try:
        yield pinned
    except BaseException:
        # A timeout does not establish failure. Keep tags and data for explicit recovery.
        raise
    else:
        _clear_append_tags(connection, components)


def _validate_append_snapshots(connection, table, tables, pinned, plans, frames_snapshot, episodes_snapshot):
    ids = {"frames": frames_snapshot, "episodes": episodes_snapshot}
    for name, count in (("frames", sum(plan["info"]["total_frames"] for plan in plans)),
                        ("episodes", sum(plan["info"]["total_episodes"] for plan in plans))):
        component = table if name == "frames" else tables[name]
        manager = component.snapshot_manager()
        previous = _tag_snapshot(connection.catalog, component.identifier, _APPEND_TAG)
        committed = manager.get_snapshot_by_id(ids[name])
        if (committed is None or ids[name] != pinned[name] + 1
                or committed.next_row_id != previous.next_row_id + count
                or manager.get_latest_snapshot().id != ids[name]):
            raise RuntimeError("LeRobot %s commit does not match the planned append snapshots." % name)
    if tables["datasets"].latest_snapshot().id != pinned["datasets"]:
        raise RuntimeError("LeRobot Dataset metadata changed during append.")
    return {_APPEND_SNAPSHOTS: json.dumps(dict(ids, datasets=pinned["datasets"]))}


def _json_native_arrow_type(data_type):
    if pa.types.is_null(data_type) or pa.types.is_boolean(data_type) \
            or pa.types.is_integer(data_type) or pa.types.is_floating(data_type) \
            or pa.types.is_string(data_type) or pa.types.is_large_string(data_type):
        return True
    if pa.types.is_list(data_type) or pa.types.is_large_list(data_type) \
            or pa.types.is_fixed_size_list(data_type):
        return _json_native_arrow_type(data_type.value_type)
    if pa.types.is_struct(data_type):
        return all(_json_native_arrow_type(field.type) for field in data_type)
    if pa.types.is_dictionary(data_type):
        return _json_native_arrow_type(data_type.value_type)
    return False


def _variant_value(value):
    def preserve_large_integers(item):
        if isinstance(item, int) and not isinstance(item, bool) \
                and not -(1 << 63) <= item < (1 << 63):
            return Decimal(item)
        if isinstance(item, dict):
            return {key: preserve_large_integers(child) for key, child in item.items()}
        if isinstance(item, list):
            return [preserve_large_integers(child) for child in item]
        return item

    variant = GenericVariant.from_python(preserve_large_integers(_json_value(value)))
    return {"value": variant.value(), "metadata": variant.metadata()}


def _episode_variant_group(original, group):
    prefix = group + "/"
    return _variant_value({key[len(prefix):]: value
                           for key, value in original.items()
                           if key.startswith(prefix)})


def _episode_variant_groups(schema):
    groups = dict.fromkeys(_EPISODE_VARIANT_GROUPS)
    for name in schema.names:
        if "/" in name:
            group, key = name.split("/", 1)
            if not group or not key:
                raise ValueError("Invalid LeRobot Episode field name %r." % name)
            groups[group] = None
    return tuple(groups)


def _validate_episode_variant(table, source_index):
    fields = [field for field in table.schema if "/" in field.name]
    groups = _episode_variant_groups(table.schema)
    for field in fields:
        if not _json_native_arrow_type(field.type):
            raise ValueError(
                "LeRobot source %d Episode field %r must use a JSON-native "
                "Arrow type; found %s."
                % (source_index, field.name, field.type))
    names = [field.name for field in fields]
    for row_index, original in enumerate(table.select(names).to_pylist()):
        for group in groups:
            try:
                _episode_variant_group(original, group)
            except (TypeError, ValueError, OverflowError) as error:
                raise ValueError(
                    "LeRobot source %d Episode row %d has invalid JSON-native "
                    "%s metadata: %s."
                    % (source_index, row_index, group, error)) from error


def _vocabulary_rows(table, label):
    if table is None:
        return None
    index = label + "_index"
    source_label = _pandas_index_column(table.schema, label)
    return [{index: row[index], label: row[source_label]}
            for row in table.select([index, source_label]).to_pylist()]


def _source_stats_json(stats):
    return None if stats is None else json.dumps(
        _json_value(stats), ensure_ascii=False, separators=(",", ":"))


def _is_quantile(key):
    return isinstance(key, str) and key.startswith("q") and key[1:].isdigit() and 0 <= int(key[1:]) <= 100


def _append_stats_arrays(arrays, summary):
    if not isinstance(summary, dict):
        raise ValueError("LeRobot statistics summary must be an object.")
    if any(key not in _STATS and not _is_quantile(key) for key in summary):
        raise ValueError("Unsupported LeRobot statistics fields.")
    missing = set(_STATS) - set(summary)
    if missing:
        raise ValueError("LeRobot statistics require min/max/mean/std/count, missing %s."
                         % ", ".join(sorted(missing)))
    values = {key: np.asarray(summary[key], dtype=np.float64 if key in ("mean", "std") else None)
              for key in _STATS}
    if any(values[key].dtype.kind not in "biuf" for key in ("min", "max")):
        raise ValueError("LeRobot statistics min and max must be numeric.")
    count = values["count"]
    if (count.shape != (1,) or count.dtype.kind not in "iuf" or not np.isfinite(count[0])
            or count[0] <= 0 or count[0] != int(count[0])):
        raise ValueError("LeRobot statistics count must be one positive integer.")
    shape = values["mean"].shape
    if any(values[key].shape != shape for key in ("min", "max", "std")):
        raise ValueError("LeRobot min/max/mean/std statistic shapes must match.")
    if arrays and arrays[0]["mean"].shape != shape:
        raise ValueError("LeRobot statistics shapes must match across Datasets.")
    arrays.append(values)


def _merge_stats(items):
    arrays = []
    for item in items:
        _append_stats_arrays(arrays, item)
    return _merge_stats_arrays(arrays)


def _merge_stats_arrays(arrays):
    """Combine population moments; quantile summaries cannot be merged exactly."""
    count = sum(int(item["count"][0]) for item in arrays)
    mean = sum(item["mean"] * item["count"] for item in arrays) / count
    variance = sum(item["count"] * (
        item["std"] ** 2 + (item["mean"] - mean) ** 2) for item in arrays) / count

    def extrema(key, reduction):
        dtype = object if all(np.issubdtype(item[key].dtype, np.integer)
                              for item in arrays) else np.float64
        return reduction([item[key].astype(dtype) for item in arrays]).tolist()

    return {
        "min": extrema("min", np.minimum.reduce),
        "max": extrema("max", np.maximum.reduce),
        "mean": mean.tolist(), "std": np.sqrt(variance).tolist(),
        "count": [count],
    }


def _batch_stats(values):
    values = np.asarray(values)
    return {"min": [values.min().item()], "max": [values.max().item()],
            "mean": [values.mean()], "std": [values.std()],
            "count": [len(values)]}


def _vocabulary(plans, kind, existing_sources=None):
    key = kind + "_table"
    tables = [plan["metadata"][key] for plan in plans]
    if all(table is None for table in tables):
        return
    singular = kind[:-1]
    index_name = singular + "_index"
    first_table = next(table for table in tables if table is not None)
    index_type = first_table.schema.field(index_name).type
    by_text = {}
    for source in existing_sources or ():
        for entry in sorted(source.get(kind) or (), key=lambda row: row[index_name]):
            text = entry[singular]
            by_text.setdefault(text, len(by_text))
    for ordinal, (plan, table) in enumerate(zip(plans, tables)):
        if table is None:
            plan[index_name] = {}
            continue
        source_label = _pandas_index_column(table.schema, singular)
        if (table.schema.field(index_name).type != index_type
                or not (pa.types.is_string(table.schema.field(source_label).type)
                        or pa.types.is_large_string(table.schema.field(source_label).type))):
            raise ValueError("LeRobot source %d has incompatible %s schema." % (ordinal, kind))
        mapping = {}
        source_texts = set()
        for row in sorted(table.select([index_name, source_label]).to_pylist(),
                          key=lambda row: row[index_name]):
            text = row[source_label]
            if text in source_texts:
                raise ValueError("LeRobot source %d has duplicate %s text %r; "
                                 "original frame IDs would be ambiguous."
                                 % (ordinal, singular, text))
            source_texts.add(text)
            mapping[row[index_name]] = by_text.setdefault(text, len(by_text))
        plan[index_name] = mapping


def _check_video_fields(shared_names, video_fields, other_video_fields):
    conflicts = sorted(shared_names & (set(video_fields) ^ set(other_video_fields)))
    if conflicts:
        raise ValueError(
            "LeRobot sources have incompatible video storage for columns: %s." % conflicts)


def _check_widened_frame_indexes(table, changes):
    widened = {change.field_names[0] for change in changes
               if isinstance(change, UpdateColumnType)}
    if not widened:
        return
    from pypaimon.table.system.system_table_loader import load

    view = table.copy_with_snapshot(table.latest_snapshot(), full_scan=True)
    builder = load("table_indexes", view).new_read_builder()
    builder.with_filter(builder.new_predicate_builder().is_in("index_type", [BTREE_IDENTIFIER, BITMAP_IDENTIFIER]))
    builder.with_projection(["index_type", "index_field_id", "index_field_name"])
    fields = {field.id: field.name for field in table.fields}
    for row in builder.new_read().to_iterator(builder.new_scan().plan().splits()):
        # Only the first key has an ID in $table_indexes. Match the remaining names
        # at comma boundaries so a field like "score,rank" is checked as a whole.
        first = fields.get(row["index_field_id"], "")
        remaining = (row["index_field_name"] or "")[len(first):] + ","
        conflicts = sorted(name for name in widened if name == first or f",{name}," in remaining)
        if conflicts:
            raise ValueError("Cannot widen LeRobot frame columns %s with an existing %s index."
                             % (conflicts, row["index_type"]))


def _validate_import_episodes(plan, ordinal, mixed_fps):
    info, metadata = plan["info"], plan["metadata"]

    def validate(video_rates):
        for table in _validated_episode_tables(metadata, video_rates, check_episode_fps=mixed_fps):
            _validate_episode_variant(table, ordinal)

    def repair_tasks():
        source = plan["source"]
        with ExitStack() as stack:
            # A Hub metadata checkout may not contain the frame Parquet files.
            dataset = (_open_import_dataset(stack, source, info, download_videos=False)
                       if source.root is None and source.file_io is None else None)
            _repair_task_metadata(dataset, info, metadata)

    try:
        video_rates = {name: _video_fps(info, info["features"][name], name)
                       for name in plan["videos"]}
        if metadata["task_indices"] is None:
            repair_tasks()
        try:
            validate(video_rates)
        except _MissingEpisodeTasks:
            repair_tasks()
            validate(video_rates)
        if plan["source"].file_io is not None:
            plan["dataset"] = _open_import_dataset(
                plan["dataset_resources"], plan["source"], info, download_videos=False,
                episodes=metadata["episodes"])
    except ValueError as error:
        raise ValueError("%s: %s" % (plan["source_label"], error)) from error


def _feature_contract(features):
    result = copy.deepcopy(features)
    for feature in result.values():
        feature.pop("nullable", None)
        if feature.get("dtype") == "video":
            feature.pop("fps", None)
            for key in ("info", "video_info"):
                details = feature.get(key)
                details = details if isinstance(details, dict) else {}
                feature[key] = {k: v for k, v in details.items()
                                if k not in _ENCODER_KEYS
                                and k != "video.fps"}
    return result


def _plan_merge(plans, extra_dataset_fields=None, schema_evolution=True,
                existing_sources=None, *, widen_numeric=False):
    first = plans[0]
    mixed_fps = len({plan["metadata"]["fps"] for plan in plans}) > 1
    frame_names = set()
    video_fields = {}
    for plan in plans:
        names = set(plan["schema"].names)
        if _DATASET_ID_COLUMN in names:
            raise ValueError("LeRobot source frame features use reserved dataset_id column.")
        _check_video_fields(frame_names & names, video_fields, plan["videos"])
        frame_names.update(names)
        video_fields.update(dict.fromkeys(plan["videos"]))
    frame_schema = _merge_schemas([plan["schema"] for plan in plans], schema_evolution,
                                  _V3_REQUIRED_FEATURE_DTYPES, widen_numeric=widen_numeric)
    metadata = {"frame_schema": frame_schema, "video_fields": tuple(video_fields)}
    frame_offset = episode_offset = 0
    for ordinal, plan in enumerate(plans):
        if first["info"].get("codebase_version") != plan["info"].get("codebase_version"):
            raise ValueError("LeRobot source %d has incompatible info.codebase_version." % ordinal)
        _validate_import_episodes(plan, ordinal, mixed_fps)
        plan["frame_offset"] = frame_offset
        plan["episode_offset"] = episode_offset
        plan["control_stats"] = {}
        frame_offset += plan["info"]["total_frames"]
        episode_offset += plan["info"]["total_episodes"]

    # Keep ungrouped fields typed and turn each slash prefix into one VARIANT column.
    groups = tuple(dict.fromkeys(group for plan in plans
                                 for group in _episode_variant_groups(
                                     plan["metadata"]["episodes_schema"])))
    if _DATASET_ID_COLUMN in groups:
        raise ValueError("LeRobot Episode VARIANT group uses reserved column dataset_id.")
    reserved_episode_fields = {_DATASET_ID_COLUMN, *groups}
    for ordinal, plan in enumerate(plans):
        conflicts = reserved_episode_fields.intersection(
            plan["metadata"]["episodes_schema"].names)
        if conflicts:
            raise ValueError("LeRobot source %d Episode uses reserved columns: %s."
                             % (ordinal, sorted(conflicts)))
    schemas = []
    for plan in plans:
        source_schema = plan["metadata"]["episodes_schema"]
        source_groups = _episode_variant_groups(source_schema)
        schemas.append(pa.schema(
            [field for field in source_schema if "/" not in field.name]
            + [pa.field(group, _VARIANT_TYPE, nullable=False,
                        metadata={b"description":
                                  _EPISODE_EXTRA_VARIANT_GROUP_DESCRIPTION.encode("utf-8")})
               for group in source_groups if group not in _EPISODE_VARIANT_GROUPS]))
    metadata["episodes_schema"] = _merge_schemas(schemas, schema_evolution, _EPISODE_CONTROL_COLUMNS)
    _vocabulary(plans, "tasks", existing_sources)
    _vocabulary(plans, "subtasks", existing_sources)
    for field in (
            pa.field(_DATASET_ID_COLUMN, pa.string(), nullable=False),
            pa.field("meta", _VARIANT_TYPE, nullable=False),
            pa.field("data", _VARIANT_TYPE, nullable=False),
            pa.field("videos", _VARIANT_TYPE, nullable=False),
            pa.field("stats", _VARIANT_TYPE, nullable=False)):
        metadata["episodes_schema"] = metadata["episodes_schema"].append(field)
    episode_names = metadata["episodes_schema"].names
    if len(episode_names) != len(set(episode_names)):
        raise ValueError("Merged LeRobot Episode schema has duplicate columns: %s."
                         % sorted(name for name in set(episode_names)
                                  if episode_names.count(name) > 1))
    metadata["datasets_table"] = pa.Table.from_pylist([
        {
            "id": plan[_DATASET_ID_COLUMN],
            "name": plan["dataset_name"],
            "info": json.dumps(_json_value(plan["info"]),
                               ensure_ascii=False, separators=(",", ":")),
            "tasks": _vocabulary_rows(plan["metadata"]["source_tasks_table"], "task"),
            "subtasks": _vocabulary_rows(plan["metadata"]["source_subtasks_table"], "subtask"),
            "stats": _source_stats_json(plan["metadata"]["stats"]),
            _READ_CONTROL_STATS_COLUMN: None,
            **plan.get("extra_dataset_fields", {}),
        }
        for plan in plans
    ], schema=pa.schema(list(_DATASETS_SCHEMA) + _text_fields_schema(extra_dataset_fields or {})))
    return metadata


def _transform_frames(plan, batch, episode):
    if "stored_controls" in plan:
        from pypaimon.multimodal.lerobot.episode_append import _transform_append_frames
        batch = _transform_append_frames(plan, batch, episode)
    # Store source IDs and compute statistics in the coordinates used by the reader.
    batch = batch.append_column(
        pa.field(_DATASET_ID_COLUMN, pa.string(), nullable=False),
        pa.array([plan[_DATASET_ID_COLUMN]] * batch.num_rows, type=pa.string()))
    for name in _CONTROLS:
        if name not in batch.column_names:
            continue
        column = batch[name]
        if name == "index":
            stat_column = pc.add_checked(
                column, pa.scalar(plan["frame_offset"], type=column.type))
        elif name == "episode_index":
            stat_column = pc.add_checked(
                column, pa.scalar(plan["episode_offset"], type=column.type))
        else:
            mapping = plan.get(name)
            stat_column = column if name == "subtask_index" and not mapping else pa.array([
                None if name == "subtask_index" and value is None
                else mapping[value]
                for value in column.to_pylist()
            ], type=column.type)
        stat_values = ([value for value in stat_column.to_pylist()
                        if value is not None]
                       if stat_column.null_count else stat_column.to_numpy())
        if len(stat_values) == 0:
            continue
        stats = _batch_stats(stat_values)
        episode_stats = plan["control_stats"].setdefault(episode, {})
        episode_stats[name] = (_merge_stats([episode_stats[name], stats])
                               if name in episode_stats else stats)
    return batch


def _merged_episodes(plans, schema):
    extra_groups = tuple(dict.fromkeys(
        group for plan in plans
        for group in _episode_variant_groups(plan["metadata"]["episodes_schema"])
        if group not in _EPISODE_VARIANT_GROUPS))
    for plan in plans:
        validated = plan["metadata"]["episodes"]
        task_indices = plan["metadata"]["task_indices"]
        episode_offset = 0
        for table in _source_episode_tables(plan["metadata"]):
            source_groups = set(_episode_variant_groups(table.schema))
            records = []
            for original in table.to_pylist():
                task_names = _episode_task_names(plan["metadata"], episode_offset, original["tasks"])
                try:
                    expected = validated[episode_offset]
                    source_tasks = _episode_task_indices(task_names, task_indices, episode_offset)
                except (IndexError, KeyError, TypeError, ValueError):
                    raise ValueError(
                        "LeRobot Episode metadata changed after validation.") from None
                if (original["episode_index"] != episode_offset
                        or original["dataset_from_index"] != expected["dataset_from_index"]
                        or original["dataset_to_index"] != expected["dataset_to_index"]
                        or original["length"] != expected["length"]
                        or source_tasks != list(expected["task_indices"])):
                    raise ValueError("LeRobot Episode metadata changed after validation.")
                row = {name: original[name] for name in schema.names
                       if name in original}
                row["tasks"] = task_names
                for group in ("meta", "data", "videos"):
                    row[group] = _episode_variant_group(original, group)
                for group in extra_groups:
                    row[group] = (_episode_variant_group(original, group)
                                  if group in source_groups
                                  else None)
                stats = {}
                for key, value in original.items():
                    if key.startswith("stats/"):
                        feature, statistic = key[6:].rsplit("/", 1)
                        stats.setdefault(feature, {})[statistic] = value
                row[_DATASET_ID_COLUMN] = plan[_DATASET_ID_COLUMN]
                row["stats"] = _variant_value(stats)
                if "stored_controls" in plan:
                    from pypaimon.multimodal.lerobot.episode_append import _append_episode_row
                    row = _append_episode_row(plan, row, episode_offset)
                records.append(row)
                episode_offset += 1
            yield pa.Table.from_pylist(records, schema=schema)
        if episode_offset != len(validated):
            raise ValueError("LeRobot Episode metadata changed after validation.")


def _store_read_control_stats(metadata, plans):
    rows = metadata["datasets_table"].to_pylist()
    for plan, row in zip(plans, rows):
        stats = {}
        for name in _CONTROLS:
            parts = [values[name] for values in plan["control_stats"].values()
                     if name in values]
            if parts:
                stats[name] = _merge_stats(parts)
        row[_READ_CONTROL_STATS_COLUMN] = json.dumps(
            _json_value(stats), ensure_ascii=False, separators=(",", ":"))
    metadata["datasets_table"] = pa.Table.from_pylist(
        rows, schema=metadata["datasets_table"].schema)


def _resolve_import_target(connection, table_name, append):
    from pypaimon.multimodal.connection import _table_exists

    prefix = connection._identifier(table_name)
    frames_name = _companion_identifier(prefix, "_frames")
    if append:
        table = connection.get_table(frames_name)
        identifiers = _companion_table_identifiers(table.raw_table)
        components = {name: connection.catalog.get_table(value) for name, value in identifiers.items()}
        for component in [table.raw_table, *components.values()]:
            if not component.options.get(CoreOptions.ROW_TRACKING_ENABLED):
                raise ValueError("LeRobot table %s requires row-tracking.enabled=true." % component.identifier)
        snapshot = components["datasets"].latest_snapshot()
        if snapshot is None or snapshot.next_row_id == 0:
            for name, suffix in _TABLE_SUFFIXES.items():
                expected = _companion_identifier(prefix, suffix)
                if Identifier.from_string(identifiers[name]) != Identifier.from_string(expected):
                    raise ValueError("LeRobot target %s has an invalid %s companion: expected %s, found %s."
                                     % (prefix, name, expected, identifiers[name]))
        return table
    if _table_exists(connection.catalog, frames_name):
        raise ValueError("LeRobot target %s already exists; use a new target table." % frames_name)

    for suffix in _TABLE_SUFFIXES.values():
        companion = _companion_identifier(prefix, suffix)
        if _table_exists(connection.catalog, companion):
            raise ValueError(
                "LeRobot target %s is incomplete. %s already exists without %s." % (prefix, companion, frames_name))
    return None


def _open_import_dataset(stack, source, info, *, download_videos, episodes=None):
    dataset = _open_resolved_dataset(
        None if source.file_io is not None else _import_lerobot_dataset(),
        source, info, download_videos=download_videos, episodes=episodes)
    if callable(getattr(dataset, "close", None)):
        stack.callback(_close_quietly, dataset, "dataset")
    return dataset


def _read_append_target(connection, table, options, tag_name):
    from pypaimon.multimodal.lerobot.dataset import _read_arrow, _source_dataset_ranges

    if options:
        raise ValueError("LeRobot append cannot change table options.")
    frames = table.raw_table
    identifiers = _companion_table_identifiers(frames)
    tables = {name: connection.catalog.get_table(identifier)
              for name, identifier in identifiers.items()}
    if any(value is not None for value in _pending_append(connection, dict(tables, frames=frames)).values()):
        raise RuntimeError("LeRobot append is pending; resolve it with recover_lerobot_append before retrying.")
    datasets_schema = _target_schema(tables["datasets"])
    if _READ_CONTROL_STATS_COLUMN in datasets_schema.names:
        field = datasets_schema.field(_READ_CONTROL_STATS_COLUMN)
        if (field.metadata or {}).get(b"description") != _READ_CONTROL_STATS_DESCRIPTION.encode("utf-8"):
            raise ValueError(
                "LeRobot append cannot use internal Dataset column %s: "
                "the existing column is user-defined." % _READ_CONTROL_STATS_COLUMN)
    components = {"frames": frames, **tables}
    if tag_name is not None:
        for component in components.values():
            if _tag_snapshot_id(connection.catalog, component.identifier, tag_name) is not None:
                raise ValueError("LeRobot tag %s already exists on %s."
                                 % (tag_name, component.identifier))
    if _DATASET_ID_COLUMN not in _target_schema(tables["episodes"]).names:
        raise ValueError("LeRobot append requires a source-local table group.")
    dataset_snapshot = tables["datasets"].latest_snapshot()
    if dataset_snapshot is None or dataset_snapshot.next_row_id == 0:
        source_rows = []
    else:
        source_rows = _read_arrow(tables["datasets"], datasets_schema.names).sort_by("id").to_pylist()
    ranges = _source_dataset_ranges(source_rows) if source_rows else []
    expected_counts = {"frames": ranges[-1][4] if ranges else 0,
                       "episodes": ranges[-1][2] if ranges else 0,
                       "datasets": len(source_rows)}
    for name, component in components.items():
        snapshot = component.latest_snapshot()
        count = (0 if snapshot is None else snapshot.total_record_count
                 if name == "datasets" else snapshot.next_row_id)
        if count != expected_counts[name]:
            instruction = "call recover_lerobot_append before appending."
            if not source_rows:
                try:
                    recoverable = bool(_initial_append_rollbacks(frames, tables["episodes"], tables["datasets"]))
                except RuntimeError:
                    recoverable = False
                if not recoverable:
                    instruction = "no valid initial import boundary; inspect existing data manually."
            raise ValueError(
                "LeRobot group %s has incomplete %s data; %s" % (table.identifier, name, instruction))
    return components, source_rows, ranges


def _plan_append_changes(components, target_schema, metadata, plans, ranges, schema_evolution):
    schemas = {name: _target_schema(component) for name, component in components.items()}
    existing_episode_schema = schemas["episodes"]
    existing_groups = set(_EPISODE_VARIANT_GROUPS)
    existing_groups.update(
        field.name for field in existing_episode_schema
        if (field.metadata or {}).get(b"description") ==
        _EPISODE_EXTRA_VARIANT_GROUP_DESCRIPTION.encode("utf-8"))
    incoming_groups = set(group for plan in plans
                          for group in _episode_variant_groups(
                              plan["metadata"]["episodes_schema"]))
    conflicts = sorted(
        name for name in set(existing_episode_schema.names) & set(metadata["episodes_schema"].names)
        if (name in existing_groups) != (name in incoming_groups))
    if conflicts:
        raise ValueError("LeRobot append Episode VARIANT groups conflict with "
                         "plain columns: %s." % conflicts)
    if ranges:
        first_info = ranges[0][0]
        for ordinal, plan in enumerate(plans):
            if first_info.get("codebase_version") != plan["info"].get("codebase_version"):
                raise ValueError("LeRobot source %d has incompatible info.codebase_version." % ordinal)
    _check_video_fields(set(target_schema.names) & set(schemas["frames"].names),
                        metadata["video_fields"], components["frames"].options.video_frame_fields())
    requests = {
        "frames": (target_schema, (*_V3_REQUIRED_FEATURE_DTYPES, _DATASET_ID_COLUMN)),
        "episodes": (metadata["episodes_schema"], (*_EPISODE_CONTROL_COLUMNS, _DATASET_ID_COLUMN)),
        "datasets": (metadata["datasets_table"].schema,
                     tuple(field.name for field in _DATASETS_SCHEMA if not field.nullable)),
    }
    changes = {}
    for name, (schema, required) in requests.items():
        try:
            changes[name] = _plan_schema_evolution(
                schemas[name], schema, schema_evolution, required,
                metadata["video_fields"] if name == "frames" else (), widen_numeric=name == "frames")
        except ValueError as error:
            raise ValueError("LeRobot cannot append to %s: %s"
                             % (components[name].identifier, error)) from error
    _validate_frame_widening(
        target_schema, [item[0] for item in ranges] + [plan["info"] for plan in plans],
        existing_schema=schemas["frames"])
    _check_widened_frame_indexes(components["frames"], changes["frames"])
    return changes


def _import_preview(connection, table_name, plans, tables, *, append):
    sources = [
        {"dataset_name": plan["dataset_name"],
         "frames": int(plan["info"]["total_frames"]),
         "episodes": int(plan["info"]["total_episodes"])}
        for plan in plans
    ]
    return {
        "operation": "append" if append else "create",
        "table_group": connection._identifier(table_name),
        "total_datasets": len(sources),
        "total_frames": sum(source["frames"] for source in sources),
        "total_episodes": sum(source["episodes"] for source in sources),
        "sources": sources,
        "tables": tables,
    }


def _load_source_plan(source, ordinal, name, resources, *, open_source, extra_dataset_fields):
    from pypaimon.multimodal.lerobot.api import _validated_counts

    resolved, info = resources.enter_context(_resolved_source(source, open_source))
    source_label = "LeRobot source %d (%s)" % (ordinal, name or resolved.path)
    try:
        hub_metadata = None
        if info is None:
            hub_metadata, info = _load_hub_metadata(resolved)
        _require_v3(info, "source %d" % ordinal)
        _validate_info_paths(info)
        _dataset_fps(info.get("fps"))
        _validated_counts(info, "source %d" % ordinal)
        _validate_v3_required_features(info)
        schema = _schema_from_info(info)
        videos = _video_feature_names(info)
        metadata = _load_dataset_metadata(hub_metadata, info, resolved)
        text_fields = _read_text_fields(resolved, extra_dataset_fields)
    except ValueError as error:
        raise ValueError("%s: %s" % (source_label, error)) from error
    return {"dataset": None, "dataset_resources": resources.enter_context(ExitStack()),
            "source": resolved, "info": info, "source_label": source_label,
            "dataset_name": name, "schema": schema, "videos": videos,
            "extra_dataset_fields": text_fields, "metadata": metadata}


def _import_sources(connection, table_name, sources, batch_size, options,
                    source_options, tag_name, parallelism=1,
                    dataset_name=None, extra_dataset_fields=None,
                    schema_evolution=True, append=False, max_parallelism=None, *, dry_run=False, dataset_id=None):
    from pypaimon.multimodal.lerobot.api import _create_target_table, _plan_target_table

    use_ray = parallelism != 1
    if use_ray:
        from pypaimon.multimodal.lerobot.ray_loader import _require_ray, _ray_source_uri
        if not dry_run:
            _require_ray()
        sources = [_ray_source_uri(source) for source in sources]
    _validate_source_kerberos(sources, source_options, "LeRobot")
    table = _resolve_import_target(connection, table_name, append)
    with ExitStack() as stack:
        resources = [stack.enter_context(ExitStack()) for _ in sources]
        open_source = partial(connection.catalog._source_file_io, source_options)
        load = partial(_load_source_plan, open_source=open_source,
                       extra_dataset_fields=extra_dataset_fields)
        names = dataset_name if dataset_name is not None else [None] * len(sources)
        workers = min(len(sources), _MAX_PREFLIGHT_WORKERS)
        with (ThreadPoolExecutor(max_workers=workers) if workers > 1 else nullcontext()) as executor:
            map_sources = executor.map if executor is not None else map
            plans = list(map_sources(load, sources, range(len(sources)), names, resources))
        source_rows = ()
        episode_append = None
        if append:
            components, source_rows, ranges = _read_append_target(connection, table, options, tag_name)
        previous = source_rows[-1]["id"] if source_rows else None
        for plan in plans:
            if dataset_id is None:
                previous = _next_dataset_uuid(previous)
            plan[_DATASET_ID_COLUMN] = previous if dataset_id is None else dataset_id
        metadata = _plan_merge(
            plans, extra_dataset_fields, schema_evolution or append,
            source_rows, widen_numeric=schema_evolution)
        target_schema = metadata["frame_schema"].append(
            pa.field(_DATASET_ID_COLUMN, pa.string(), nullable=False))
        if append:
            if dataset_id is not None:
                from pypaimon.multimodal.lerobot.episode_append import _plan_episode_append
                episode_append = _plan_episode_append(
                    table.raw_table, components["episodes"], source_rows, plans, dataset_id)
            changes = _plan_append_changes(components, target_schema, metadata, plans, ranges, schema_evolution)
        else:
            _validate_frame_widening(target_schema, [plan["info"] for plan in plans])
            try:
                frames_name, frames_schema = _plan_target_table(
                    connection, table_name, target_schema, options, metadata["video_fields"])
                companions = _plan_metadata_tables(metadata, frames_schema)
            except ValueError as error:
                raise ValueError("LeRobot cannot create table group %s: %s"
                                 % (connection._identifier(table_name), error)) from error

        if dry_run:
            if append:
                tables = {
                    name: {"identifier": str(component.identifier),
                           "changes": [json.loads(JSON.to_json(change)) for change in changes[name]]}
                    for name, component in components.items()
                }
            else:
                tables = {
                    name: {"identifier": identifier,
                           "columns": [{"name": field.name, "type": str(field.type)}
                                       for field in schema.fields]}
                    for name, (identifier, schema) in {"frames": (frames_name, frames_schema), **companions}.items()
                }
            return _import_preview(connection, table_name, plans, tables, append=append)

        for plan in plans:
            if plan["dataset"] is None:
                plan["dataset"] = _open_import_dataset(
                    plan["dataset_resources"], plan["source"], plan["info"],
                    download_videos=bool(plan["videos"]))
        if not append:
            table = _create_target_table(connection, frames_name, frames_schema)
            tables = _prepare_metadata_tables(connection, companions)
        else:
            for name, component_changes in changes.items():
                if component_changes:
                    connection.catalog.alter_table(components[name].identifier, component_changes)
            # Writers and Ray workers must use the reloaded schema, including new field IDs.
            table = connection.get_table(table.identifier)
            tables = {name: connection.catalog.get_table(components[name].identifier)
                      for name in ("episodes", "datasets")}
            frame_offset = ranges[-1][4] if ranges else 0
            episode_offset = ranges[-1][2] if ranges else 0
            if episode_append is None:
                for plan in plans:
                    plan["frame_offset"] += frame_offset
                    plan["episode_offset"] += episode_offset
            metadata["datasets_table"] = pa.Table.from_pylist(
                metadata["datasets_table"].to_pylist(), schema=_target_schema(tables["datasets"]))
            append_snapshots = stack.enter_context(
                _recover_failed_append(connection, table_name) if source_rows else
                _recover_failed_dataset_append(connection, table_name))
        episode_schema = _target_schema(tables["episodes"])
        # Append validation also requires a single data snapshot per component.
        frames = _initial_import_table(table.raw_table)
        episodes = _initial_import_table(tables["episodes"])
        commit = frames.new_batch_write_builder().new_commit()
        stack.callback(commit.close)
        episode_builder = episodes.new_batch_write_builder()
        episode_commit = episode_builder.new_commit()
        stack.callback(episode_commit.close)
        # Initialize all three lazy committers before local or Ray writers stage files.
        commit.publisher()
        episode_commit.publisher()
        with closing(tables["datasets"].new_batch_write_builder().new_commit()) as dataset_commit:
            dataset_commit.publisher()
        episode_write = episode_builder.new_write()
        stack.callback(episode_write.close)
        episode_commit_started = False
        episode_messages = None
        initial_properties = None
        try:
            messages = []
            try:
                if use_ray:
                    from pypaimon.multimodal.lerobot.ray_loader import _prepare_sources_ray
                    messages = _prepare_sources_ray(
                        table.raw_table, plans, open_source, batch_size, parallelism, max_parallelism)
                for plan in plans:
                    if not use_ray:
                        messages.extend(_prepare_dataset(
                            table.raw_table, plan["dataset"], plan["info"], plan["source"],
                            plan["schema"], batch_size, plan["metadata"], plan["videos"],
                            transform=partial(_transform_frames, plan)))
                    plan["dataset_resources"].close()
                    plan["dataset"] = None
                _store_read_control_stats(metadata, plans)
                for episodes in _merged_episodes(plans, episode_schema):
                    strict_arrow_table(episodes, episode_schema,
                                       "merged Episodes", 0, "LeRobot")
                    episode_write.write_arrow(episodes)
                episode_messages = episode_write.prepare_commit()
                if append and not source_rows:
                    # Retain an empty snapshot so the first append can roll back.
                    snapshots = {}
                    for name, component in (("frames", table.raw_table), ("episodes", tables["episodes"]),
                                            ("datasets", tables["datasets"])):
                        snapshot = component.latest_snapshot()
                        if snapshot is None or not snapshot.uuid:
                            _append_arrow(component, pa.Table.from_batches(
                                [], schema=_target_schema(component)), allow_empty=True)
                            snapshot = component.latest_snapshot()
                        if snapshot is None or not snapshot.uuid or snapshot.next_row_id != 0:
                            raise RuntimeError("LeRobot first import requires empty component snapshots.")
                        snapshots[name] = {"id": snapshot.id, "uuid": snapshot.uuid}
                    initial_properties = {_INITIAL_APPEND_PROPERTY: json.dumps({
                        "group": table.raw_table.location(), "id": str(uuid.uuid4()), "snapshots": snapshots})}
            except BaseException:
                commit.abort(messages)
                raise
            commit_messages = (partial(_commit_messages, snapshot_properties=initial_properties)
                               if initial_properties is not None else _commit_messages)
            frames_snapshot = commit_messages(commit, messages)
            episode_commit_started = True
            episodes_snapshot = commit_messages(episode_commit, episode_messages)
        finally:
            if not episode_commit_started:
                if episode_messages is None:
                    episode_write.abort()
                else:
                    episode_commit.abort(episode_messages)
        if not append:
            _commit_metadata(connection, tables, tag_name, metadata, table.identifier,
                             frames_snapshot, episodes_snapshot)
        else:
            publication = (_validate_append_snapshots(
                connection, table.raw_table, tables, append_snapshots, plans, frames_snapshot, episodes_snapshot)
                if source_rows else None)
            for column in ("dataset_id", "index"):
                if initial_properties is None:
                    if table.raw_table.create_global_index(column, index_type="btree") <= 0:
                        raise RuntimeError("LeRobot append did not refresh %s index." % column)
                else:
                    from pypaimon.globalindex.create_global_index import GlobalIndexBuilder

                    index_messages = GlobalIndexBuilder(table.raw_table, column).build()
                    if not index_messages:
                        raise RuntimeError("LeRobot append did not refresh %s index." % column)
                    with closing(table.raw_table.new_batch_write_builder().new_commit()) as index_commit:
                        _commit_messages(index_commit, index_messages, snapshot_properties=initial_properties)
            if publication is not None:
                indexed = table.raw_table.latest_snapshot()
                before = _tag_snapshot(connection.catalog, table.identifier, _APPEND_TAG)
                expected = before.next_row_id + sum(plan["info"]["total_frames"] for plan in plans)
                if indexed.next_row_id != expected:
                    raise RuntimeError("LeRobot Frames changed during index refresh.")
                published = json.loads(publication[_APPEND_SNAPSHOTS])
                published["frames"] = indexed.id
                for name, component in (("frames", table.raw_table), ("episodes", tables["episodes"])):
                    _create_tag(connection.catalog, component.identifier, _PUBLISHED_TAG, published[name])
                publication[_APPEND_SNAPSHOTS] = json.dumps(published)
            if episode_append is None:
                if _append_arrow(tables["datasets"], metadata["datasets_table"],
                                 snapshot_properties=publication) is None:
                    raise RuntimeError("LeRobot append did not commit Dataset metadata.")
            else:
                from pypaimon.multimodal.lerobot.episode_append import _finish_episode_append
                from pypaimon.multimodal.lerobot.metadata import _overwrite_arrow
                _overwrite_arrow(tables["datasets"], _finish_episode_append(
                    episode_append, plans, _target_schema(tables["datasets"])), snapshot_properties=publication)
            if tag_name is not None:
                from pypaimon.multimodal.lerobot.metadata import create_lerobot_tag
                create_lerobot_tag(connection, table_name, tag_name)
