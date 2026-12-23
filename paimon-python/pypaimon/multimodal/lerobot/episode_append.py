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

"""Append imported Episodes without changing their destination Dataset UUID."""

import copy
import json
from collections import Counter

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from pypaimon.data.generic_variant import GenericVariant
from pypaimon.multimodal.lerobot.aggregate import (
    _CONTROLS, _READ_CONTROL_STATS_COLUMN, _REBUILT_INFO, _STATS,
    _batch_stats, _feature_contract, _is_quantile, _merge_stats,
    _vocabulary_rows,
)
from pypaimon.multimodal.lerobot.dataset import _source_dataset_ranges, _source_vocabulary
from pypaimon.multimodal.lerobot.metadata import _positive_integer
from pypaimon.multimodal.table import _target_schema


def _batches(table, dataset_id, columns):
    builder = table.new_read_builder()
    builder.with_filter(builder.new_predicate_builder().equal("dataset_id", dataset_id))
    builder.with_projection(columns)
    return builder.new_read()._to_managed_arrow_batch_reader(builder.new_scan().plan().splits())


def _shift_stats(stats, offset):
    result = copy.deepcopy(stats)
    for key in (key for key in result if key in ("min", "max", "mean") or _is_quantile(key)):
        if result.get(key) is not None:
            result[key] = [value + offset for value in result[key]]
    return result


def _remap_controls(table, source, old_range, old_maps, new_range, new_maps, controls=_CONTROLS):
    original = json.loads(source.get(_READ_CONTROL_STATS_COLUMN) or "{}")
    result, scan = {}, {}
    names = _target_schema(table).names
    for name in controls:
        if name not in names:
            continue
        if name == "subtask_index" and original and name not in original:
            continue
        if name in ("index", "episode_index"):
            position = 3 if name == "index" else 1
            offset = new_range[position] - old_range[position]
            mapping = None
        else:
            before, after = old_maps.get(name), new_maps.get(name)
            if name == "subtask_index" and not before and not after:
                if name in original:
                    result[name] = original[name]
                elif "subtask_index" in json.loads(source["info"])["features"]:
                    scan[name] = 0
                continue
            if not before or after is None:
                continue
            deltas = {after[key] - before[key] for key in before}
            offset = next(iter(deltas)) if len(deltas) == 1 else None
            mapping = after
        if offset is not None and name in original:
            result[name] = _shift_stats(original[name], offset)
        else:
            scan[name] = mapping if mapping is not None else new_range[position]
    if scan:
        with _batches(table, source["id"], list(scan)) as batches:
            for batch in batches:
                for name, mapping in scan.items():
                    values = batch[name].to_pylist()
                    values = [mapping[value] if isinstance(mapping, dict) else value + mapping
                              for value in values if value is not None]
                    if values:
                        stats = _batch_stats(values)
                        result[name] = (_merge_stats([result[name], stats])
                                        if name in result else stats)
    return result


def _maps(sources):
    result = [{} for _ in sources]
    for singular in ("task", "subtask"):
        _, maps = _source_vocabulary(sources, singular)
        for row, mapping in zip(result, maps or [[] for _ in sources]):
            row[singular + "_index"] = mapping if isinstance(mapping, dict) else dict(enumerate(mapping))
    return result


def _file_groups(info):
    return [("meta", "episodes/"), ("data", "")] + [
        ("videos", name + "/") for name, feature in info["features"].items()
        if feature["dtype"] == "video"]


def _file_coordinate(values, prefix):
    pair = tuple(values.get(prefix + name) for name in ("chunk_index", "file_index"))
    return pair if all(isinstance(value, int) and not isinstance(value, bool) and value >= 0
                       for value in pair) else None


def _encode_variant(value):
    variant = GenericVariant.from_python(value)
    return {"value": variant.value(), "metadata": variant.metadata()}


def _append_stats(parts):
    # Match LeRobot 0.7 bounds; summaries cannot recover exact global quantiles.
    quantiles = {key for part in parts for key in part if _is_quantile(key)}
    if any(any(part.get(key) is None for key in quantiles) for part in parts):
        raise ValueError("Episode append requires matching quantile statistics in every source.")
    result = _merge_stats([{key: value for key, value in part.items() if key not in quantiles}
                           for part in parts])
    for key in sorted(quantiles):
        if any(np.asarray(part[key]).shape != np.asarray(part["mean"]).shape for part in parts):
            raise ValueError("Episode append quantile shapes must match the mean.")
        reduction = np.minimum.reduce if int(key[1:]) <= 50 else np.maximum.reduce
        result[key] = reduction([np.asarray(part[key], dtype=np.float64) for part in parts]).tolist()
    return result


def _plan_episode_append(frames, episodes, sources, plans, dataset_id):
    ids = [row["id"] for row in sources]
    if dataset_id not in ids:
        raise ValueError("Unknown Dataset UUID: %s." % dataset_id)
    if not {"meta", "data", "videos", "stats"}.issubset(_target_schema(episodes).names):
        raise ValueError("Episode append requires an imported LeRobot v3 Dataset.")
    ordinal = ids.index(dataset_id)
    rows = copy.deepcopy(sources)
    target = rows[ordinal]
    info = json.loads(target["info"])
    parts = [json.loads(target["stats"])] if target["stats"] is not None else []
    incoming_stats = [plan["metadata"]["stats"] for plan in plans]
    if any((part is None) != (target["stats"] is None) for part in incoming_stats):
        raise ValueError("Episode append requires statistics for every source or none.")
    parts.extend(part for part in incoming_stats if part is not None)
    merged_stats = {}
    if parts:
        names = {name for part in parts for name in part if name not in _CONTROLS}
        for name in sorted(names):
            if any(name not in part for part in parts):
                raise ValueError("Episode append is missing statistics for feature %s." % name)
            merged_stats[name] = _append_stats([part[name] for part in parts])
    chunk_size = _positive_integer(info.get("chunks_size", 1000), "chunks_size")
    frame_offset, episode_offset = info["total_frames"], info["total_episodes"]
    vocabularies = {}
    for singular in ("task", "subtask"):
        entries = target[singular + "s"] or []
        vocabularies[singular] = {entry[singular]: entry[singular + "_index"] for entry in entries}
    raw_subtasks = "subtask_index" in info["features"] and target["subtasks"] is None
    for plan in plans:
        if "meta/pypaimon/source" in plan["metadata"]["episodes_schema"].names:
            raise ValueError("Episode append has conflicting reserved field meta/pypaimon/source.")
        incoming = plan["info"]
        for metadata in (info, incoming):
            if metadata.get("splits", {"train": "0:%d" % metadata["total_episodes"]}) != {
                    "train": "0:%d" % metadata["total_episodes"]}:
                raise ValueError("Episode append requires a full train split.")
        for key in ("fps", "robot_type", "codebase_version"):
            if incoming.get(key) != info.get(key):
                raise ValueError("Episode append requires matching info.%s." % key)
        if _feature_contract(incoming["features"]) != _feature_contract(info["features"]):
            raise ValueError("Episode append requires matching feature contracts.")
        if "subtask_index" in info["features"] and (
                (plan["metadata"]["source_subtasks_table"] is None) != raw_subtasks):
            raise ValueError("Episode append requires matching subtask vocabulary availability.")
        for name, feature in info["features"].items():
            other = incoming["features"][name]
            if other.get("nullable"):
                feature["nullable"] = True
            if feature["dtype"] == "video":
                for key in ("info", "video_info"):
                    left, right = feature.get(key), other.get(key)
                    left = left if isinstance(left, dict) else {}
                    right = right if isinstance(right, dict) else {}
                    feature[key] = {name: value for name, value in left.items() if right.get(name) == value}
        for key, value in incoming.items():
            if key not in _REBUILT_INFO and key not in ("features", "fps", "robot_type", "codebase_version"):
                if key in info and info[key] != value:
                    raise ValueError("Episode append has conflicting info.%s." % key)
                info[key] = value
        for key, value in plan.get("extra_dataset_fields", {}).items():
            if value is None:
                continue
            previous = target.get(key)
            if isinstance(value, dict) and isinstance(previous, list):
                previous = dict(previous)
            if isinstance(value, dict) and isinstance(previous, dict):
                if any(name in previous and previous[name] != item for name, item in value.items()):
                    raise ValueError("Episode append has conflicting Dataset field %s." % key)
                value = dict(previous, **value)
            elif previous is not None and previous != value:
                raise ValueError("Episode append has conflicting Dataset field %s." % key)
            target[key] = value
        stored = {"index": frame_offset, "episode_index": episode_offset}
        for singular, vocabulary in vocabularies.items():
            entries = _vocabulary_rows(plan["metadata"]["source_%ss_table" % singular], singular) or []
            mapping = {}
            next_id = max(vocabulary.values(), default=-1) + 1
            for entry in entries:
                text = entry[singular]
                if text not in vocabulary:
                    vocabulary[text] = next_id
                    next_id += 1
                mapping[entry[singular + "_index"]] = vocabulary[text]
            stored[singular + "_index"] = 0 if singular == "subtask" and raw_subtasks else mapping
        plan.update(stored_controls=stored, stored_control_stats={}, control_histograms={})
        plan["nonlinear_controls"] = {
            name for name, mapping in stored.items() if isinstance(mapping, dict)
            and len({value - key for key, value in mapping.items()}) > 1}
        frame_offset += incoming["total_frames"]
        episode_offset += incoming["total_episodes"]
    for singular, vocabulary in vocabularies.items():
        entries = [{singular + "_index": index, singular: text}
                   for text, index in sorted(vocabulary.items(), key=lambda item: item[1])]
        declared = singular + "_index" in info["features"]
        if singular == "subtask" and raw_subtasks:
            info.pop("total_subtasks", None)
            continue
        target[singular + "s"] = entries if declared else None
        if declared:
            info["total_%ss" % singular] = len(entries)
    episode_schema = _target_schema(episodes)
    for plan in plans:
        for index in range(len(plan["metadata"]["episodes"])):
            episode = plan["metadata"]["episodes"][index]
            controls = plan["stored_controls"]
            for name, value in (("episode_index", index + controls["episode_index"]),
                                ("dataset_from_index", episode["dataset_from_index"] + controls["index"]),
                                ("dataset_to_index", episode["dataset_to_index"] + controls["index"])):
                try:
                    pa.scalar(value, type=episode_schema.field(name).type)
                except (OverflowError, pa.ArrowInvalid, pa.ArrowTypeError) as error:
                    raise ValueError("Episode append %s=%d exceeds the stored %s schema."
                                     % (name, value, episode_schema.field(name).type)) from error
    info.update(total_frames=frame_offset, total_episodes=episode_offset,
                splits={"train": "0:%d" % episode_offset})
    target["info"] = json.dumps(info, ensure_ascii=False)
    old_ranges, new_ranges = _source_dataset_ranges(sources), _source_dataset_ranges(rows)
    old_maps, new_maps = _maps(sources), _maps(rows)
    local_maps = {name: {key: key for key in mapping} for name, mapping in old_maps[ordinal].items()}
    local_stats = {}
    if target["stats"] is not None:
        read_stats = json.loads(sources[ordinal].get(_READ_CONTROL_STATS_COLUMN) or "{}")
        # Only this internal cache is derived from written Frames, unlike source stats.
        stored_stats = read_stats.get("local", {})
        controls = [name for name in _CONTROLS if name in _target_schema(frames).names
                    and (name != "subtask_index" or not read_stats or name in read_stats)]
        local_stats = {name: stored_stats[name] for name in controls
                       if isinstance(stored_stats.get(name), dict)
                       and all(stored_stats[name].get(key) is not None for key in _STATS)
                       and stored_stats[name]["count"] == read_stats.get(name, {}).get("count")}
        missing = [name for name in controls if name not in local_stats]
        if missing:
            local_stats.update(_remap_controls(
                frames, sources[ordinal], old_ranges[ordinal], old_maps[ordinal],
                (None, 0, 0, 0, 0), local_maps, controls=missing))
    for index, row in enumerate(rows):
        row[_READ_CONTROL_STATS_COLUMN] = _remap_controls(
            frames, sources[index], old_ranges[index], old_maps[index], new_ranges[index], new_maps[index])
        previous = json.loads(sources[index].get(_READ_CONTROL_STATS_COLUMN) or "{}")
        if "local" in previous:
            row[_READ_CONTROL_STATS_COLUMN]["local"] = previous["local"]
    files = {group: set() for group in _file_groups(info)}
    with _batches(episodes, dataset_id, ["meta", "data", "videos"]) as batches:
        for batch in batches:
            for row in batch.to_pylist():
                groups = {name: GenericVariant.from_arrow_struct(value).to_python()
                          for name, value in row.items()}
                for group, coordinates in files.items():
                    column, prefix = group
                    values = groups[column]
                    coordinate = _file_coordinate(values, prefix)
                    if coordinate is not None:
                        coordinates.add(coordinate)
    next_chunks = {group: (max((chunk for chunk, _ in coords), default=-1) + 1) * chunk_size
                   for group, coords in files.items()}
    for plan in plans:
        plan.update(frame_offset=new_ranges[ordinal][3], episode_offset=new_ranges[ordinal][1],
                    file_coordinates={}, file_groups=files, next_chunks=next_chunks, chunk_size=chunk_size)
        for name in ("task_index", "subtask_index"):
            plan[name] = new_maps[ordinal][name]
    return {"rows": rows, "ordinal": ordinal, "local_stats": local_stats,
            "merged_stats": merged_stats}


def _transform_append_frames(plan, batch, episode):
    stats = plan["stored_control_stats"].setdefault(episode, {})
    for name, mapping in plan["stored_controls"].items():
        if name not in batch.column_names:
            continue
        column = batch[name]
        values = (pa.array([None if value is None else mapping[value] for value in column.to_pylist()],
                           type=column.type) if isinstance(mapping, dict) else
                  pc.add_checked(column, pa.scalar(mapping, type=column.type)))
        batch = batch.set_column(batch.schema.get_field_index(name), batch.schema.field(name), values)
        present = [value for value in values.to_pylist() if value is not None]
        if present:
            summary = _batch_stats(present)
            stats[name] = _merge_stats([stats[name], summary]) if name in stats else summary
            if name in plan["nonlinear_controls"]:
                histogram = plan["control_histograms"].setdefault(episode, {}).setdefault(name, Counter())
                histogram.update(present)
    return batch


def _append_episode_row(plan, row, original_index):
    row["episode_index"] += plan["stored_controls"]["episode_index"]
    for name in ("dataset_from_index", "dataset_to_index"):
        row[name] += plan["stored_controls"]["index"]
    stats = GenericVariant.from_arrow_struct(row["stats"]).to_python()
    for name, summary in plan["stored_control_stats"].get(original_index, {}).items():
        original = stats.get(name, {})
        mapping = plan["stored_controls"][name]
        offsets = {value - key for key, value in mapping.items()} if isinstance(mapping, dict) else {mapping}
        if len(offsets) == 1:
            original = _shift_stats(original, next(iter(offsets)))
        else:
            histogram = plan["control_histograms"][original_index][name]
            values = sorted(histogram)
            cumulative = np.cumsum([histogram[value] for value in values])
            for key in (key for key in original if _is_quantile(key)):
                if original.get(key) is not None:
                    position = (int(cumulative[-1]) - 1) * int(key[1:]) / 100
                    lower = int(position)
                    ranks = [lower, min(lower + 1, int(cumulative[-1]) - 1)]
                    left, right = [values[index] for index in np.searchsorted(cumulative, ranks, side="right")]
                    original[key] = [left + (right - left) * (position - lower)]
        stats[name] = dict(original, **summary)
    row["stats"] = _encode_variant(stats)
    groups = {name: GenericVariant.from_arrow_struct(row[name]).to_python()
              for name in ("meta", "data", "videos")}
    source = plan["source"]
    origin = dict({name: copy.deepcopy(value) for name, value in groups.items() if value},
                  path=source.root.as_uri() if source.root is not None else source.path,
                  episode_index=original_index,
                  data_path=plan["info"].get("data_path"), video_path=plan["info"].get("video_path"))
    for group, coordinates in plan["file_groups"].items():
        column, prefix = group
        values = groups[column]
        keys = prefix + "chunk_index", prefix + "file_index"
        source = _file_coordinate(values, prefix)
        if source is not None:
            mapping = plan["file_coordinates"].setdefault(group, {})
            if source not in mapping:
                coordinate = divmod(plan["next_chunks"][group], plan["chunk_size"])
                plan["next_chunks"][group] += 1
                mapping[source] = coordinate
                coordinates.add(coordinate)
            values.update(zip(keys, mapping[source]))
    groups["meta"]["pypaimon/source"] = origin
    for column, values in groups.items():
        row[column] = _encode_variant(values)
    return row


def _finish_episode_append(state, plans, schema):
    rows, target = state["rows"], state["rows"][state["ordinal"]]
    parts = [json.loads(target["stats"])] if target["stats"] is not None else []
    parts += [plan["metadata"]["stats"] for plan in plans if plan["metadata"]["stats"] is not None]
    if parts:
        stats = copy.deepcopy(state["merged_stats"])
        for name in _CONTROLS:
            summaries = ([state["local_stats"][name]] if name in state["local_stats"] else [])
            summaries += [stats[name] for plan in plans for stats in plan["stored_control_stats"].values()
                          if name in stats]
            if summaries:
                stats[name] = _merge_stats(summaries)
        target[_READ_CONTROL_STATS_COLUMN]["local"] = {
            name: stats[name] for name in _CONTROLS if name in stats}
        target["stats"] = json.dumps(stats, ensure_ascii=False)
    for plan in plans:
        for name in _CONTROLS:
            summaries = [stats[name] for stats in plan["control_stats"].values() if name in stats]
            if name in target[_READ_CONTROL_STATS_COLUMN]:
                summaries.insert(0, target[_READ_CONTROL_STATS_COLUMN][name])
            if summaries:
                target[_READ_CONTROL_STATS_COLUMN][name] = _merge_stats(summaries)
    info = json.loads(target["info"])
    if "total_videos" in info:
        info["total_videos"] = sum(len(coords) for (column, _), coords in plans[0]["file_groups"].items()
                                   if column == "videos")
    if "total_chunks" in info:
        info["total_chunks"] = len({chunk for chunk, _ in plans[0]["file_groups"][("data", "")]})
    target["info"] = json.dumps(info, ensure_ascii=False)
    for row in rows:
        row[_READ_CONTROL_STATS_COLUMN] = json.dumps(row[_READ_CONTROL_STATS_COLUMN], ensure_ascii=False)
    return pa.Table.from_pylist(rows, schema=schema)
