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
from contextlib import ExitStack, contextmanager

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from pypaimon import Schema as PaimonSchema
from pypaimon.data.generic_variant import GenericVariant
from pypaimon.multimodal.arrow_utils import strict_arrow_table
from pypaimon.multimodal.lerobot.loader import (
    _commit_messages, _prepare_dataset, _video_fps,
)
from pypaimon.multimodal.lerobot.metadata import (
    _EPISODE_CONTROL_COLUMNS, _TABLE_SUFFIXES, _append_arrow,
    _commit_metadata, _companion_identifier, _companion_table_identifiers,
    _create_tag, _delete_tag, _dataset_fps, _json_value, _load_dataset_metadata, _tag_snapshot_id,
    _episode_task_indices, _metadata_table, _metadata_write_tables,
    _prepare_metadata_tables,
    _source_episode_tables, _validated_episode_tables,
)
from pypaimon.multimodal.lerobot.schema import (
    _V3_REQUIRED_FEATURE_DTYPES, _merge_schemas, _plan_schema_evolution,
    _require_v3, _schema_from_info, _validate_lerobot_schema, _validate_v3_required_features,
    _video_feature_names,
)
from pypaimon.multimodal.lerobot.source import (
    _close_quietly, _import_lerobot_dataset, _load_hub_info,
    _open_resolved_dataset, _pandas_index_column, _resolved_source,
    _validate_info_paths,
)
from pypaimon.multimodal.source_utils import _validate_source_kerberos
from pypaimon.multimodal.table import _target_schema
from pypaimon.multimodal.lerobot.text_fields import _read_text_fields, _text_fields_schema


_CONTROLS = ("index", "episode_index", "task_index", "subtask_index")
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


def _json_table(table):
    return {row["key"]: json.loads(row["value"]) for row in table.to_pylist()}


_LEGACY_APPEND_TAG = "__paimon_lerobot_append_pending"
_APPEND_TAG = "__paimon_lerobot_append_pending_v1"
_APPEND_SNAPSHOTS = "paimon.lerobot.append.snapshots"


def _append_components(connection, table_name):
    frames = connection.get_table(_companion_identifier(
        connection._identifier(table_name), "_frames")).raw_table
    identifiers = _companion_table_identifiers(frames)
    return {"frames": frames, **{name: connection.catalog.get_table(identifiers[name])
                                 for name in ("episodes", "datasets")}}


def _pending_append(connection, components):
    if any(_tag_snapshot_id(connection.catalog, table.identifier, _LEGACY_APPEND_TAG) is not None
           for table in components.values()):
        raise RuntimeError("Legacy LeRobot append tag has unknown ownership; inspect it manually. "
                           "It will not be removed by recovery.")
    return {name: _tag_snapshot_id(connection.catalog, table.identifier, _APPEND_TAG)
            for name, table in components.items()}


def _clear_append_tags(connection, components):
    # Remove the publication marker last. Any partial cleanup still blocks writes.
    for name in ("frames", "episodes", "datasets"):
        _delete_tag(connection.catalog, components[name].identifier, _APPEND_TAG)


def _recover_incomplete_append(connection, table_name, *, commits_resolved=False):
    """Recover pinned snapshots only after outstanding commits have been resolved."""
    components = _append_components(connection, table_name)
    pinned = _pending_append(connection, components)
    if not any(value is not None for value in pinned.values()):
        from pypaimon.multimodal.lerobot.dataset import _read_arrow, _source_dataset_ranges
        sources = _read_arrow(components["datasets"], ["id", "info"]).sort_by("id").to_pylist()
        ranges = _source_dataset_ranges(sources)
        for name, expected in (("frames", ranges[-1][4]), ("episodes", ranges[-1][2])):
            latest = components[name].snapshot_manager().get_latest_snapshot()
            if latest is None or latest.next_row_id != expected:
                raise RuntimeError("LeRobot recovery has no pinned %s snapshot; cannot recover by row count." % name)
        return []
    if not commits_resolved:
        raise RuntimeError("LeRobot append has an uncertain outcome. Stop writers and resolve outstanding "
                           "catalog commits before calling recover_lerobot_append(commits_resolved=True).")
    latest = components["datasets"].snapshot_manager().get_latest_snapshot()
    publication = json.loads((latest.properties or {}).get(_APPEND_SNAPSHOTS, "null"))
    if publication and publication["datasets"] == pinned["datasets"]:
        targets = publication
    elif latest.id == pinned["datasets"]:
        targets = pinned
        if any(pinned[name] is None for name in ("frames", "episodes")):
            # No data writes start until all three tags exist.
            from pypaimon.multimodal.lerobot.dataset import _read_arrow, _source_dataset_ranges
            sources = _read_arrow(components["datasets"], ["id", "info"]).sort_by("id").to_pylist()
            ranges = _source_dataset_ranges(sources)
            for name, count in (("frames", ranges[-1][4]), ("episodes", ranges[-1][2])):
                current = components[name].snapshot_manager().get_latest_snapshot()
                if (current.next_row_id != count
                        or (pinned[name] is not None and current.id != pinned[name])):
                    raise RuntimeError("LeRobot component changed during partial pinning; recovery stopped.")
            _clear_append_tags(connection, components)
            return []
    else:
        raise RuntimeError("LeRobot Dataset publication does not match the pinned append; recovery stopped.")
    # Validate both identities before rolling back either component.
    snapshots = {}
    for name in ("frames", "episodes"):
        if targets[name] is None:
            raise RuntimeError("LeRobot recovery is missing the pinned %s snapshot." % name)
        snapshots[name] = components[name].snapshot_manager().get_snapshot_by_id(targets[name])
        if snapshots[name] is None:
            raise RuntimeError("LeRobot recovery snapshot for %s has expired." % name)
    restored = []
    for name, snapshot in snapshots.items():
        table = components[name]
        if table.snapshot_manager().get_latest_snapshot().id != snapshot.id:
            table.rollback_to(snapshot.id)
            restored.append(name)
    _clear_append_tags(connection, components)
    return restored


@contextmanager
def _recover_failed_append(connection, table_name):
    components = _append_components(connection, table_name)
    if any(value is not None for value in _pending_append(connection, components).values()):
        raise RuntimeError("LeRobot append is pending; resolve it with recover_lerobot_append before retrying.")
    pinned = {name: table.snapshot_manager().get_latest_snapshot().id
              for name, table in components.items()}
    # Pin the rollback boundary across process restarts.
    for name in ("datasets", "frames", "episodes"):
        _create_tag(connection.catalog, components[name].identifier, _APPEND_TAG, pinned[name])
    try:
        yield pinned
    except BaseException:
        # A timeout does not establish failure. Keep tags and data for explicit recovery.
        raise
    else:
        _clear_append_tags(connection, components)


def _validate_append_snapshots(table, tables, pinned, plans, frames_snapshot, episodes_snapshot):
    ids = {"frames": frames_snapshot, "episodes": episodes_snapshot}
    for name, count in (("frames", sum(plan["info"]["total_frames"] for plan in plans)),
                        ("episodes", sum(plan["info"]["total_episodes"] for plan in plans))):
        component = table if name == "frames" else tables[name]
        manager = component.snapshot_manager()
        previous = manager.get_snapshot_by_id(pinned[name])
        committed = manager.get_snapshot_by_id(ids[name])
        if (committed is None or ids[name] != pinned[name] + 1
                or committed.next_row_id != previous.next_row_id + count
                or manager.get_latest_snapshot().id != ids[name]):
            raise RuntimeError("LeRobot %s commit does not match the planned append snapshots." % name)
    if tables["datasets"].snapshot_manager().get_latest_snapshot().id != pinned["datasets"]:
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


def _stats_json(table):
    return None if table is None else json.dumps(
        _json_table(table), ensure_ascii=False, separators=(",", ":"))


def _merge_stats(items):
    """Combine population moments; quantile summaries cannot be merged exactly."""
    if any(any(key not in _STATS and not (
            len(key) == 3 and key[0] == "q" and key[1:].isdigit() and 0 < int(key[1:]) < 100)
            for key in item) for item in items):
        raise ValueError("Unsupported LeRobot statistics fields.")
    if any(not set(_STATS).issubset(item) for item in items):
        raise ValueError("LeRobot statistics require min/max/mean/std/count.")
    arrays = [{key: np.asarray(item[key], dtype=np.float64 if key in ("mean", "std") else None)
               for key in _STATS}
              for item in items]
    first = arrays[0]
    for item in arrays:
        if any(item[key].shape != first[key].shape for key in _STATS):
            raise ValueError("LeRobot statistics shapes must match.")
        count = item["count"]
        if count.shape != (1,) or not np.all(np.isfinite(count)) \
                or np.any(count <= 0) or np.any(count != np.floor(count)):
            raise ValueError("LeRobot statistics count must be one positive integer.")
        if any(item[key].shape != item["mean"].shape for key in ("min", "max", "std")):
            raise ValueError("LeRobot statistic shapes must match their mean.")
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
        return None
    singular = kind[:-1]
    index_name = singular + "_index"
    first_table = next(table for table in tables if table is not None)
    schema = first_table.schema
    label = _pandas_index_column(schema, singular)
    schema = first_table.select([index_name, label]).schema
    rows, by_text = [], {}
    for source in existing_sources or ():
        for entry in sorted(source.get(kind) or (), key=lambda row: row[index_name]):
            text = entry[singular]
            if text not in by_text:
                by_text[text] = len(rows)
                rows.append({index_name: len(rows), label: text})
    for ordinal, (plan, table) in enumerate(zip(plans, tables)):
        if table is None:
            plan[index_name] = {}
            continue
        source_label = _pandas_index_column(table.schema, singular)
        if (not table.schema.field(index_name).equals(
                schema.field(index_name), check_metadata=False)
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
            if text not in by_text:
                by_text[text] = len(rows)
                rows.append({index_name: len(rows), label: text})
            mapping[row[index_name]] = by_text[text]
        plan[index_name] = mapping
    return pa.Table.from_pylist(rows, schema=schema)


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
                existing_sources=None):
    first = plans[0]
    mixed_fps = len({plan["metadata"]["fps"] for plan in plans}) > 1
    reserved_frame_fields = {_DATASET_ID_COLUMN}
    for plan in plans:
        if reserved_frame_fields.intersection(plan["schema"].names):
            raise ValueError("LeRobot source frame features use reserved dataset_id column.")
    frame_schema = _merge_schemas([plan["schema"] for plan in plans], schema_evolution,
                                  _V3_REQUIRED_FEATURE_DTYPES)
    features, contracts = {}, {}
    for ordinal, plan in enumerate(plans):
        for name, feature in plan["info"]["features"].items():
            contract = _feature_contract({name: feature})[name]
            if name in contracts and contracts[name] != contract:
                raise ValueError("LeRobot source %d has incompatible features.%s." % (ordinal, name))
            contracts[name] = contract
            features.setdefault(name, copy.deepcopy(feature))
    for field in frame_schema:
        if field.nullable:
            features[field.name]["nullable"] = True
    info = copy.deepcopy(first["info"])
    info["features"] = features
    metadata = dict(first["metadata"])
    metadata["frame_schema"] = frame_schema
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
    frame_offset = episode_offset = 0
    for ordinal, plan in enumerate(plans):
        other = plan["info"]
        compared_keys = ("codebase_version", "robot_type")
        for key in compared_keys:
            if info.get(key) != other.get(key):
                raise ValueError("LeRobot source %d has incompatible info.%s." % (ordinal, key))
        # Validate every Episode before creating any target table.
        try:
            for name in plan["videos"]:
                _video_fps(other, other["features"][name], name)
            for table in _validated_episode_tables(
                    plan["metadata"], plan["videos"], check_episode_fps=mixed_fps):
                _validate_episode_variant(table, ordinal)
        except ValueError as error:
            raise ValueError("LeRobot source %d: %s" % (ordinal, error)) from error
        plan["frame_offset"] = frame_offset
        plan["episode_offset"] = episode_offset
        plan["control_stats"] = {}
        frame_offset += other["total_frames"]
        episode_offset += other["total_episodes"]
    for key in list(info):
        if key not in _REBUILT_INFO and key not in ("codebase_version", "robot_type", "fps") \
                and any(plan["info"].get(key) != info[key] for plan in plans):
            del info[key]
    metadata["tasks_table"] = _vocabulary(plans, "tasks", existing_sources)
    metadata["subtasks_table"] = _vocabulary(plans, "subtasks", existing_sources)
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
    # Use the same Arrow-to-Paimon conversion as table creation before creating frames.
    PaimonSchema.from_pyarrow_schema(metadata["episodes_schema"])
    metadata["datasets_table"] = pa.Table.from_pylist([
        {
            "id": plan[_DATASET_ID_COLUMN],
            "name": plan["dataset_name"],
            "info": json.dumps(_json_value(plan["info"]),
                               ensure_ascii=False, separators=(",", ":")),
            "tasks": _vocabulary_rows(plan["metadata"]["source_tasks_table"], "task"),
            "subtasks": _vocabulary_rows(plan["metadata"]["source_subtasks_table"], "subtask"),
            "stats": _stats_json(plan["metadata"]["stats_table"]),
            _READ_CONTROL_STATS_COLUMN: None,
            **plan.get("extra_dataset_fields", {}),
        }
        for ordinal, plan in enumerate(plans)
    ], schema=pa.schema(list(_DATASETS_SCHEMA) + _text_fields_schema(extra_dataset_fields or {})))
    info.update(total_frames=frame_offset, total_episodes=episode_offset,
                total_tasks=metadata["tasks_table"].num_rows,
                splits={"train": "0:%d" % episode_offset})
    info.pop("fps_mode", None)
    if mixed_fps:
        info["fps"] = None
        for feature in info["features"].values():
            if feature.get("dtype") != "video":
                continue
            feature.pop("fps", None)
            for key in ("info", "video_info"):
                if isinstance(feature.get(key), dict):
                    feature[key].pop("video.fps", None)
    if metadata["subtasks_table"] is not None:
        info["total_subtasks"] = metadata["subtasks_table"].num_rows
    for key in ("total_chunks", "total_videos", "data_path", "video_path",
                "chunks_size", "data_files_size_in_mb", "video_files_size_in_mb"):
        info.pop(key, None)
    # Encoder descriptions are not training features. Retain only shared values.
    for name in _video_feature_names(info):
        for key in ("info", "video_info"):
            details = [p["info"]["features"][name].get(key) for p in plans
                       if name in p["info"]["features"]]
            details = [d if isinstance(d, dict) else {} for d in details]
            info["features"][name][key] = {
                k: v for k, v in details[0].items()
                if all(d.get(k) == v for d in details[1:])}
    stats = [p["metadata"]["stats_table"] for p in plans]
    if any(s is None for s in stats) and not all(s is None for s in stats):
        raise ValueError("LeRobot stats must be present in all sources or absent in all.")
    merged_stats = None
    if stats[0] is not None:
        decoded = [_json_table(s) for s in stats]
        names = dict.fromkeys(name for item in decoded for name in item)
        merged_stats = {
            name: (decoded[0][name] if len(decoded) == 1 else
                   _merge_stats([item[name] for item in decoded if name in item]))
            for name in names if name not in _CONTROLS}
    metadata["info_table"] = _metadata_table(info)
    metadata["stats_table"] = (None if merged_stats is None
                               else _metadata_table(merged_stats))
    return metadata, merged_stats


def _transform_frames(plan, batch, episode):
    if "stored_controls" in plan:
        from pypaimon.multimodal.lerobot.episode_append import _transform_append_frames
        batch = _transform_append_frames(plan, batch, episode)
    batch = batch.append_column(
        pa.field(_DATASET_ID_COLUMN, pa.string(), nullable=False),
        pa.array([plan[_DATASET_ID_COLUMN]] * batch.num_rows, type=pa.string()))
    for name in _CONTROLS:
        if name not in batch.column_names:
            continue
        column = batch[name]
        if name == "index":
            offset = plan["frame_offset"]
            values = column
            stat_column = pc.add_checked(
                column, pa.scalar(offset, type=column.type))
        elif name == "episode_index":
            values = column
            stat_column = pc.add_checked(
                column, pa.scalar(plan["episode_offset"], type=column.type))
        else:
            mapping = plan[name]
            mapped = pa.array([
                None if name == "subtask_index" and value is None
                else mapping[value]
                for value in column.to_pylist()
            ], type=column.type)
            values = column
        batch = batch.set_column(batch.schema.get_field_index(name), batch.schema.field(name), values)
        if name in ("task_index", "subtask_index"):
            stat_column = mapped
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
                try:
                    expected = validated[episode_offset]
                    source_tasks = _episode_task_indices(
                        original["tasks"], task_indices, episode_offset)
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
        return connection.get_table(frames_name)
    if _table_exists(connection.catalog, frames_name):
        raise ValueError("LeRobot target %s already exists; use a new target table." % frames_name)

    for suffix in _TABLE_SUFFIXES.values():
        companion = _companion_identifier(prefix, suffix)
        if _table_exists(connection.catalog, companion):
            raise ValueError(
                "LeRobot target %s is incomplete. %s already exists without %s." % (prefix, companion, frames_name))
    return None


def _import_sources(connection, table_name, sources, batch_size, options,
                    source_options, tag_name, parallelism=1,
                    dataset_name=None, extra_dataset_fields=None,
                    schema_evolution=True, append=False, dataset_id=None, max_parallelism=None):
    from functools import partial
    from pypaimon.multimodal.lerobot.api import _create_target_table, _validated_counts

    use_ray = parallelism != 1
    if use_ray:
        from pypaimon.multimodal.lerobot.ray_loader import _require_ray, _ray_source_uri
        _require_ray()
        sources = [_ray_source_uri(source) for source in sources]
    _validate_source_kerberos(sources, source_options, "LeRobot")
    table = _resolve_import_target(connection, table_name, append)
    with ExitStack() as stack:
        plans = []
        for ordinal, source in enumerate(sources):
            resolved, info = stack.enter_context(_resolved_source(source, source_options))
            if info is None:
                info = _load_hub_info(resolved)
            _require_v3(info, "source %d" % ordinal)
            _validate_info_paths(info)
            _dataset_fps(info.get("fps"))
            _validated_counts(info, "source %d" % ordinal)
            _validate_v3_required_features(info)
            schema = _schema_from_info(info)
            videos = _video_feature_names(info)
            dataset = _open_resolved_dataset(
                None if resolved.file_io is not None else _import_lerobot_dataset(),
                resolved, info, download_videos=bool(videos))
            dataset_resources = stack.enter_context(ExitStack())
            if callable(getattr(dataset, "close", None)):
                dataset_resources.callback(_close_quietly, dataset, "dataset")
            plans.append({"dataset": dataset, "dataset_resources": dataset_resources,
                          "source": resolved, "info": info,
                          _DATASET_ID_COLUMN: None,
                          "dataset_name": (dataset_name[ordinal] if dataset_name is not None
                                           else None),
                          "schema": schema, "videos": videos,
                          "extra_dataset_fields": _read_text_fields(resolved, extra_dataset_fields),
                          "metadata": _load_dataset_metadata(dataset, info, resolved)})
        existing = None
        episode_append = None
        if table is not None:
            if options:
                raise ValueError("LeRobot append cannot change table options.")
            from pypaimon.multimodal.lerobot.dataset import (
                _read_arrow, _source_dataset_ranges,
            )
            identifiers = _companion_table_identifiers(table.raw_table)
            tables = {name: connection.catalog.get_table(identifier)
                      for name, identifier in identifiers.items()}
            if any(value is not None for value in _pending_append(
                    connection, dict(tables, frames=table.raw_table)).values()):
                raise RuntimeError("LeRobot append is pending; resolve it with recover_lerobot_append before retrying.")
            datasets_schema = _target_schema(tables["datasets"])
            if _READ_CONTROL_STATS_COLUMN in datasets_schema.names:
                field = datasets_schema.field(_READ_CONTROL_STATS_COLUMN)
                if (field.metadata or {}).get(b"description") != \
                        _READ_CONTROL_STATS_DESCRIPTION.encode("utf-8"):
                    raise ValueError(
                        "LeRobot append cannot use internal Dataset column %s: "
                        "the existing column is user-defined."
                        % _READ_CONTROL_STATS_COLUMN)
            if tag_name is not None:
                for component in (table.raw_table, *tables.values()):
                    if _tag_snapshot_id(connection.catalog, component.identifier,
                                        tag_name) is not None:
                        raise ValueError("LeRobot tag %s already exists on %s."
                                         % (tag_name, component.identifier))
            if _DATASET_ID_COLUMN not in _target_schema(tables["episodes"]).names:
                raise ValueError("LeRobot append requires a source-local table group.")
            columns = None if dataset_id is not None else ["id", "info", "tasks", "subtasks", "stats"]
            source_rows = _read_arrow(tables["datasets"], columns).sort_by("id").to_pylist()
            if not source_rows:
                raise ValueError("LeRobot append requires an initialized table group.")
            ranges = _source_dataset_ranges(source_rows)
            expected_counts = {"frames": ranges[-1][4],
                               "episodes": ranges[-1][2],
                               "datasets": len(source_rows)}
            for name, component in (("frames", table.raw_table),
                                    ("episodes", tables["episodes"]),
                                    ("datasets", tables["datasets"])):
                snapshot = component.snapshot_manager().get_latest_snapshot()
                count = (None if snapshot is None else snapshot.total_record_count
                         if name == "datasets" else snapshot.next_row_id)
                if count != expected_counts[name]:
                    raise ValueError(
                        "LeRobot group has incomplete %s data; call "
                        "recover_lerobot_append before appending." % name)
            existing = (table, tables, source_rows, ranges)
        previous = source_rows[-1]["id"] if existing is not None else None
        for plan in plans:
            if dataset_id is None:
                previous = _next_dataset_uuid(previous)
            plan[_DATASET_ID_COLUMN] = dataset_id if dataset_id is not None else previous
        metadata, stats = _plan_merge(
            plans, extra_dataset_fields, schema_evolution if existing is None else True,
            source_rows if existing is not None else None)
        target_schema = metadata["frame_schema"]
        target_schema = target_schema.append(
            pa.field(_DATASET_ID_COLUMN, pa.string(), nullable=False))
        if existing is None:
            table = _create_target_table(connection, table_name, target_schema,
                                         options, metadata,
                                         _video_feature_names(_json_table(metadata["info_table"])))
            tables = _prepare_metadata_tables(connection, table.raw_table, metadata)
        else:
            table, tables, source_rows, ranges = existing
            existing_episode_schema = _target_schema(tables["episodes"])
            existing_groups = set(_EPISODE_VARIANT_GROUPS)
            existing_groups.update(
                field.name for field in existing_episode_schema
                if (field.metadata or {}).get(b"description") ==
                _EPISODE_EXTRA_VARIANT_GROUP_DESCRIPTION.encode("utf-8"))
            incoming_groups = set(group for plan in plans
                                  for group in _episode_variant_groups(
                                      plan["metadata"]["episodes_schema"]))
            conflicts = sorted(
                name for name in set(existing_episode_schema.names)
                & set(metadata["episodes_schema"].names)
                if (name in existing_groups) != (name in incoming_groups))
            if conflicts:
                raise ValueError("LeRobot append Episode VARIANT groups conflict with "
                                 "plain columns: %s." % conflicts)
            first_info = ranges[0][0]
            old_features = {}
            for source in source_rows:
                old_features.update(_feature_contract(json.loads(source["info"])["features"]))
            for ordinal, plan in enumerate(plans):
                for key in ("codebase_version", "robot_type"):
                    if first_info.get(key) != plan["info"].get(key):
                        raise ValueError(
                            "LeRobot source %d has incompatible info.%s."
                            % (ordinal, key))
                new_features = _feature_contract(plan["info"]["features"])
                for name in old_features.keys() & new_features.keys():
                    if old_features[name] != new_features[name]:
                        raise ValueError("LeRobot source %d has incompatible features.%s."
                                         % (ordinal, name))
            old_stats = source_rows[0]["stats"]
            new_stats = metadata["datasets_table"]["stats"][0].as_py()
            if (old_stats is None) != (new_stats is None):
                raise ValueError("LeRobot append has incompatible statistics.")
            if dataset_id is not None:
                from pypaimon.multimodal.lerobot.episode_append import _plan_episode_append
                episode_append = _plan_episode_append(
                    table.raw_table, tables["episodes"], source_rows, plans, dataset_id)
            _validate_lerobot_schema(target_schema, _target_schema(table.raw_table), "append")
            # Validate every component before making any catalog changes.
            requests = [
                (table.raw_table, target_schema, (*_V3_REQUIRED_FEATURE_DTYPES, _DATASET_ID_COLUMN)),
                (tables["episodes"], metadata["episodes_schema"],
                 (*_EPISODE_CONTROL_COLUMNS, _DATASET_ID_COLUMN)),
                (tables["datasets"], metadata["datasets_table"].schema,
                 tuple(field.name for field in _DATASETS_SCHEMA if not field.nullable)),
            ]
            video_fields = _video_feature_names(_json_table(metadata["info_table"]))
            changes = [_plan_schema_evolution(
                _target_schema(component), schema, schema_evolution, required,
                video_fields if ordinal == 0 else ())
                for ordinal, (component, schema, required) in enumerate(requests)]
            for (component, _, _), component_changes in zip(requests, changes):
                if component_changes:
                    connection.catalog.alter_table(component.identifier, component_changes)
            # Writers and Ray workers must use the reloaded schema, including new field IDs.
            table = connection.get_table(table.identifier)
            tables = {name: connection.catalog.get_table(component.identifier)
                      for name, component in tables.items()}
            frame_offset = ranges[-1][4]
            episode_offset = ranges[-1][2]
            for plan in plans:
                if dataset_id is None:
                    plan["frame_offset"] += frame_offset
                    plan["episode_offset"] += episode_offset
            metadata["datasets_table"] = pa.Table.from_pylist(
                metadata["datasets_table"].to_pylist(),
                schema=_target_schema(tables["datasets"]))
        if existing is not None:
            append_snapshots = stack.enter_context(_recover_failed_append(connection, table_name))
        tables = _metadata_write_tables(tables)
        episode_schema = _target_schema(tables["episodes"])
        commit = table.raw_table.new_batch_write_builder().new_commit()
        stack.callback(commit.close)
        episode_builder = tables["episodes"].new_batch_write_builder()
        episode_commit = episode_builder.new_commit()
        stack.callback(episode_commit.close)
        episode_write = episode_builder.new_write()
        stack.callback(episode_write.close)
        episode_commit_started = False
        episode_messages = None
        try:
            messages = []
            try:
                if use_ray:
                    from pypaimon.multimodal.lerobot.ray_loader import _prepare_sources_ray
                    messages = _prepare_sources_ray(
                        table.raw_table, plans, source_options, batch_size, parallelism, max_parallelism)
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
            except BaseException:
                commit.abort(messages)
                raise
            frames_snapshot = _commit_messages(commit, messages)
            episode_commit_started = True
            episodes_snapshot = _commit_messages(episode_commit, episode_messages)
        finally:
            if not episode_commit_started:
                if episode_messages is None:
                    episode_write.abort()
                else:
                    episode_commit.abort(episode_messages)
        if existing is None and stats is not None:
            for name in _CONTROLS:
                parts = [s[name] for p in plans for s in p["control_stats"].values() if name in s]
                if parts:
                    stats[name] = _merge_stats(parts)
                else:
                    stats.pop(name, None)
            metadata["stats_table"] = _metadata_table(stats)
        if existing is None:
            _commit_metadata(connection, tables, tag_name, metadata, table.identifier,
                             frames_snapshot, episodes_snapshot)
        else:
            publication = _validate_append_snapshots(
                table.raw_table, tables, append_snapshots, plans, frames_snapshot, episodes_snapshot)
            for column in ("dataset_id", "index"):
                if table.raw_table.create_global_index(column, index_type="btree") <= 0:
                    raise RuntimeError("LeRobot append did not refresh %s index."
                                       % column)
            indexed = table.raw_table.snapshot_manager().get_latest_snapshot()
            data_snapshot = table.raw_table.snapshot_manager().get_snapshot_by_id(frames_snapshot)
            if indexed.next_row_id != data_snapshot.next_row_id:
                raise RuntimeError("LeRobot Frames changed during index refresh.")
            published = json.loads(publication[_APPEND_SNAPSHOTS])
            published["frames"] = indexed.id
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
