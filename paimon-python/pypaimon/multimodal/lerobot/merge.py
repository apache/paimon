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

"""Merge stored LeRobot Datasets into a new, independent Dataset."""

import copy
import json
import logging
import os
import pickle
import sys
from contextlib import ExitStack, closing

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from pypaimon.catalog.catalog_exception import TableNotExistException
from pypaimon.data.generic_variant import GenericVariant
from pypaimon.multimodal.lerobot.aggregate import (
    _CONTROLS, _READ_CONTROL_STATS_COLUMN, _READ_CONTROL_STATS_DESCRIPTION,
    _batch_stats,
    _merge_stats, _next_dataset_uuid, _resolve_import_target,
)
from pypaimon.multimodal.lerobot.api import _create_target_table, _plan_target_table
from pypaimon.multimodal.lerobot.dataset import (
    _component_table, _merged_source_info, _read_arrow, _source_dataset_ranges, _source_vocabulary,
)
from pypaimon.multimodal.lerobot.loader import _commit_messages, _validate_frame_controls
from pypaimon.multimodal.lerobot.metadata import (
    _commit_metadata, _companion_identifier, _companion_table_identifiers, _dataset_fps,
    _COMPANION_OPTION_KEYS, _episode_task_indices,
    _metadata_write_tables, _plan_metadata_tables, _prepare_metadata_tables, _validate_tag_name,
)
from pypaimon.multimodal.lerobot.reader import _PaimonTableFrameReader
from pypaimon.multimodal.lerobot.schema import _video_feature_names, _widen_frame_feature
from pypaimon.multimodal.table import _target_schema
from pypaimon.read.read_support import _ParquetRowGroupCacheRequest
from pypaimon.snapshot.time_travel_util import TimeTravelUtil


_QUANTILES = ("q01", "q10", "q50", "q90", "q99")
_LOGGER = logging.getLogger(__name__)


def merge_lerobot_datasets(connection, table_name, source_table, *, dataset_ids=None,
                           dataset_name=None, batch_size=1024, options=None,
                           source_tag=None, tag_name=None):
    """Merge stored Datasets into a new group and return its Dataset UUID."""
    if sys.version_info < (3, 10):
        raise RuntimeError("merge_lerobot_datasets requires Python 3.10 or newer.")
    if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer.")
    if not isinstance(source_table, str) or not source_table.strip():
        raise ValueError("source_table must be a non-blank table name or group prefix.")
    if dataset_name is not None and (not isinstance(dataset_name, str) or not dataset_name.strip()):
        raise ValueError("dataset_name must be a non-blank string.")
    for tag in (source_tag, tag_name):
        if tag is not None:
            _validate_tag_name(tag)
    if dataset_ids is not None and (
            not isinstance(dataset_ids, (list, tuple)) or not dataset_ids
            or any(not isinstance(value, str) for value in dataset_ids)
            or len(set(dataset_ids)) != len(dataset_ids)):
        raise ValueError("dataset_ids must be a non-empty list of distinct Dataset UUIDs.")
    _resolve_import_target(connection, table_name, append=False)
    source = _source_tables(connection, source_table, source_tag)
    dataset_schema = _target_schema(source["datasets"])
    sources_table = _read_arrow(source["datasets"]).sort_by("id")
    if _READ_CONTROL_STATS_COLUMN in dataset_schema.names and (
            dataset_schema.field(_READ_CONTROL_STATS_COLUMN).metadata or {}).get(b"description") != \
            _READ_CONTROL_STATS_DESCRIPTION.encode("utf-8"):
        raise ValueError("Source Dataset column %r conflicts with internal control statistics."
                         % _READ_CONTROL_STATS_COLUMN)
    sources = sources_table.to_pylist()
    ranges = _source_dataset_ranges(sources)
    if not ranges:
        raise ValueError("Source group has no Datasets.")
    if TimeTravelUtil.resolve_snapshot(source["frames"]).next_row_id != ranges[-1][4]:
        raise ValueError("Source frames and Dataset metadata disagree; finish or recover its append.")
    by_id = {row["id"]: row for row in sources}
    ids = list(dataset_ids) if dataset_ids is not None else list(by_id)
    unknown = set(ids) - set(by_id)
    if unknown:
        raise ValueError("Unknown Dataset UUIDs: %s." % sorted(unknown))
    selected = [by_id[value] for value in ids]
    tasks, task_maps = _vocabulary(selected, "task")
    subtasks, subtask_maps = _vocabulary(selected, "subtask")
    infos = [json.loads(row["info"]) for row in selected]
    first = infos[0]
    chunk_size = first.get("chunks_size", 1000)
    if isinstance(chunk_size, bool) or not isinstance(chunk_size, int) or chunk_size <= 0:
        raise ValueError("chunks_size must be a positive integer.")
    for info in infos:
        _dataset_fps(info.get("fps"))
    for info in infos[1:]:
        for key in ("fps", "robot_type", "codebase_version"):
            if info.get(key) != first.get(key):
                raise ValueError("Merged Datasets must have the same %s." % key)
        if _feature_contract(info["features"]) != _feature_contract(first["features"]):
            raise ValueError("Merged Datasets must have the same feature contracts.")
    source_schema = _target_schema(source["frames"])
    info = _merged_source_info(selected, tasks, subtasks, source_schema)
    if subtasks is None:
        info.pop("total_subtasks", None)
    if len(selected) == 1:
        info["features"] = copy.deepcopy(first["features"])
        for name, feature in info["features"].items():
            if name in source_schema.names:
                _widen_frame_feature(feature, source_schema.field(name))
    # Remap file coordinates for subsequent LeRobot exports.
    for key in ("data_path", "video_path", "chunks_size"):
        if key in first:
            info[key] = first[key]
    merged_id = _next_dataset_uuid(sources[-1]["id"])
    dataset = dict(selected[0], id=merged_id, name=dataset_name.strip() if dataset_name is not None else None,
                   tasks=tasks, subtasks=subtasks)
    for field in sources_table.schema.names:
        if field not in ("id", "name", "info", "tasks", "subtasks", "stats", _READ_CONTROL_STATS_COLUMN) \
                and any(row[field] != dataset[field] for row in selected):
            raise ValueError("Merged Dataset extension %r differs between sources." % field)
    dataset["info"] = json.dumps(info, ensure_ascii=False)
    global_stats = _source_stats(selected)
    if TimeTravelUtil.resolve_snapshot(source["episodes"]).total_record_count != ranges[-1][2]:
        raise ValueError("Source Episodes and Dataset metadata disagree.")
    frame_fields = set(info["features"]) | {"dataset_id"}
    if not frame_fields.issubset(source_schema.names):
        raise ValueError("Source frame schema is missing selected Dataset features.")
    frame_schema = pa.schema([field for field in source_schema if field.name in frame_fields],
                             metadata=source_schema.metadata)
    episode_schema = _target_schema(source["episodes"])
    metadata = {"episodes_schema": episode_schema,
                "datasets_table": pa.Table.from_pylist([dataset], schema=dataset_schema)}
    # Validate indexed reads before creating output tables.
    with ExitStack() as stack:
        episode_groups = _prepare_episodes(source["episodes"], selected, batch_size, stack)
        reader = _PaimonTableFrameReader(source["frames"], columns=frame_schema.names,
                                         row_group_cache=_ParquetRowGroupCacheRequest(64 * 1024 * 1024),
                                         require_index=True)
        stack.callback(reader.close)
        for ordinal, selected_source in enumerate(selected):
            columns = frame_schema.names if ordinal == 0 else ["dataset_id", "index"]
            _read_frames(reader, [(selected_source["id"], 0)], columns)
        frames_name, frames_schema = _plan_target_table(
            connection, table_name, frame_schema, options, _video_feature_names(info))
        companions = _plan_metadata_tables(metadata, frames_schema)
        commit_started = [False, False]
        frames = _create_target_table(connection, frames_name, frames_schema)
        tables = {}
        for name, definition in companions.items():
            table = _prepare_metadata_tables(connection, {name: definition})[name]
            tables[name] = table
        tables = _metadata_write_tables(tables)
        frame_builder = frames.raw_table.new_batch_write_builder()
        episode_builder = tables["episodes"].new_batch_write_builder()
        frame_commit = frame_builder.new_commit()
        stack.callback(frame_commit.close)
        episode_commit = episode_builder.new_commit()
        stack.callback(episode_commit.close)
        frame_write = frame_builder.new_write()
        stack.callback(frame_write.close)
        episode_write = episode_builder.new_write()
        stack.callback(episode_write.close)
        frame_write.with_blob_uri_reader_factory(source["frames"].file_io.uri_reader_factory)
        messages = [None, None]
        try:
            _copy_frames(reader, frame_write, episode_write, frame_schema, episode_schema,
                         selected, episode_groups, task_maps, subtask_maps, merged_id,
                         batch_size, global_stats, chunk_size)
            dataset["stats"] = (json.dumps(global_stats, ensure_ascii=False)
                                if selected[0]["stats"] is not None else None)
            if _READ_CONTROL_STATS_COLUMN in dataset:
                dataset[_READ_CONTROL_STATS_COLUMN] = json.dumps(
                    {name: global_stats[name] for name in _CONTROLS if name in global_stats})
            metadata["datasets_table"] = pa.Table.from_pylist([dataset], schema=dataset_schema)
            messages[0] = frame_write.prepare_commit()
            messages[1] = episode_write.prepare_commit()
            commit_started[0] = True
            frame_snapshot = _commit_messages(frame_commit, messages[0])
            commit_started[1] = True
            episode_snapshot = _commit_messages(episode_commit, messages[1])
            _commit_metadata(connection, tables, tag_name, metadata, frames.identifier,
                             frame_snapshot, episode_snapshot)
        except BaseException:
            for index, (writer, commit) in enumerate(((frame_write, frame_commit),
                                                     (episode_write, episode_commit))):
                if not commit_started[index]:
                    try:
                        if messages[index] is None:
                            writer.abort()
                        else:
                            commit.abort(messages[index])
                    except Exception:
                        _LOGGER.exception("Failed to abort unpublished LeRobot files.")
            raise
    return merged_id


def _source_tables(connection, name, tag):
    try:
        candidate = connection.catalog.get_table(connection._identifier(name))
    except TableNotExistException:
        candidate = None
    if candidate is not None and all(candidate.table_schema.options.get(key)
                                     for key in _COMPANION_OPTION_KEYS.values()):
        frames = connection.get_table(name).raw_table
    else:
        frames = connection.get_table(_companion_identifier(connection._table_identifier(name), "_frames")).raw_table
    tables = {"frames": frames, **{
        key: connection.catalog.get_table(value)
        for key, value in _companion_table_identifiers(frames).items()}}
    pinned = {}
    for key, table in tables.items():
        table = _component_table(connection.catalog, table, tag)
        if key in ("frames", "episodes") and "dataset_id" not in _target_schema(table).names:
            raise ValueError("LeRobot merge requires a source-local table group with dataset_id.")
        snapshot = TimeTravelUtil.resolve_snapshot(table)
        if snapshot is None:
            raise ValueError("Source LeRobot %s table has no snapshot." % key)
        pinned[key] = table._copy_with_snapshot(snapshot) \
            .copy_without_time_travel({"blob-as-descriptor": "true"})
    return pinned


def _vocabulary(sources, singular):
    vocabulary, mappings = _source_vocabulary(sources, singular)
    if singular == "subtask" and any(source.get("subtasks") is None for source in sources):
        return None, [None if source.get("subtasks") is None else {
            entry["subtask_index"]: entry["subtask_index"] for entry in source["subtasks"]
        } for source in sources]
    return vocabulary.reset_index().to_dict("records"), [
        mapping if isinstance(mapping, dict) else dict(enumerate(mapping)) for mapping in mappings]


def _feature_contract(features):
    result = copy.deepcopy(features)
    for feature in result.values():
        feature.pop("nullable", None)
        if feature.get("dtype") == "video":
            feature.pop("fps", None)
            for key in ("info", "video_info"):
                details = feature.get(key)
                feature[key] = {k: v for k, v in (details if isinstance(details, dict) else {}).items()
                                if k not in {
                                    "video.fps", "video.codec", "video.pix_fmt", "video.gop_size", "video.crf",
                                    "video.encoder", "video.extra_options", "video.video_backend",
                                    "video.has_audio", "has_audio", "video.bit_rate"}}
    return result


def _source_stats(sources):
    if any((source["stats"] is None) != (sources[0]["stats"] is None) for source in sources):
        raise ValueError("Merged Datasets must agree on statistics metadata.")
    parts = {}
    for source in sources:
        for name, stats in json.loads(source["stats"] or "{}").items():
            if name not in _CONTROLS:
                parts.setdefault(name, []).append(stats)
    result = {}
    for name, values in parts.items():
        if len(values) != len(sources):
            raise ValueError("Feature %r is missing statistics in a selected Dataset." % name)
        combined = _merge_stats(values)
        for source, value in zip(sources, values):
            info = json.loads(source["info"])
            feature = info["features"].get(name)
            if feature is None:
                raise ValueError("Statistics refer to undeclared feature %r." % name)
            if feature.get("dtype") not in ("image", "video") and value["count"] != [info["total_frames"]]:
                raise ValueError("Feature %r statistics do not cover every Dataset frame." % name)
        result[name] = values[0] if len(values) == 1 else combined
        if len(values) > 1:
            # Keep count-weighted summaries independent of the installed LeRobot version.
            for key in _QUANTILES:
                if all(value.get(key) is not None for value in values):
                    result[name][key] = np.average(
                        np.asarray([value[key] for value in values], dtype=np.float64),
                        axis=0, weights=[value["count"][0] for value in values]).tolist()
    return result


def _decode_variant(value):
    return GenericVariant.from_arrow_struct(value).to_python() if value is not None else {}


def _encode_variant(value):
    variant = GenericVariant.from_python(value)
    return {"value": variant.value(), "metadata": variant.metadata()}


def _file_coordinates(value, mappings, source_id, chunk_size, prefixes):
    value = copy.deepcopy(value)
    for prefix in prefixes:
        key, file_key = prefix + "chunk_index", prefix + "file_index"
        if value.get(key) is None or value.get(file_key) is None:
            continue
        indices = mappings.setdefault(prefix, {})
        source_key = (source_id, value[key], value[file_key])
        index = indices.setdefault(source_key, len(indices))
        value[key], value[file_key] = divmod(index, chunk_size)
    return value


def _read_frames(reader, keys, columns):
    batch = reader.read_keys(keys, columns).sort_by("index")
    if list(zip(batch["dataset_id"].to_pylist(), batch["index"].to_pylist())) != keys:
        raise ValueError("Source LeRobot frame keys are missing or duplicated.")
    return batch


def _prepare_episodes(table, sources, batch_size, stack):
    import sqlite3
    from tempfile import TemporaryDirectory

    directory = stack.enter_context(TemporaryDirectory(prefix="paimon_lerobot_merge_"))
    database = sqlite3.connect(os.path.join(directory, "episodes.sqlite"))
    stack.callback(database.close)
    database.execute("PRAGMA cache_size = -2048")
    database.execute("CREATE TABLE episodes (source_ordinal INTEGER NOT NULL, episode_index INTEGER NOT NULL, "
                     "frame_begin INTEGER NOT NULL, frame_end INTEGER NOT NULL, length INTEGER NOT NULL, "
                     "payload BLOB NOT NULL, PRIMARY KEY (source_ordinal, episode_index))")
    ordinals = {source["id"]: index for index, source in enumerate(sources)}
    builder = table.copy({"read.batch-size": str(batch_size)}).new_read_builder()
    builder.with_filter(builder.new_predicate_builder().is_in("dataset_id", list(ordinals)))
    try:
        with database, builder.new_read()._to_managed_arrow_batch_reader(
                builder.new_scan().plan().splits(), parallelism=1) as batches:
            for batch in batches:
                for offset in range(0, batch.num_rows, batch_size):
                    database.executemany("INSERT INTO episodes VALUES (?, ?, ?, ?, ?, ?)", (
                        (ordinals[row["dataset_id"]], row["episode_index"], row["dataset_from_index"],
                         row["dataset_to_index"], row["length"], pickle.dumps(row, protocol=pickle.HIGHEST_PROTOCOL))
                        for row in batch.slice(offset, batch_size).to_pylist()
                        if row["dataset_id"] in ordinals))
    except sqlite3.IntegrityError as error:
        raise ValueError("Source Episodes have missing or duplicated keys or ranges.") from error
    groups = []
    for ordinal, source in enumerate(sources):
        info = json.loads(source["info"])
        summaries = json.loads(source["stats"] or "{}")
        sampled = {name: 0 for name, stats in summaries.items()
                   if info["features"].get(name, {}).get("dtype") in ("image", "video")
                   and stats.get("count") != [info["total_frames"]]}
        expected = count = 0
        columns = "episode_index, frame_begin, frame_end, length" + (", payload" if sampled else "")
        with closing(database.execute(
                "SELECT " + columns + " FROM episodes "
                "WHERE source_ordinal = ? ORDER BY episode_index", (ordinal,))) as cursor:
            for rows in iter(lambda: cursor.fetchmany(batch_size), []):
                for record in rows:
                    index, begin, end, length = record[:4]
                    if index != count or begin != expected or length <= 0 or end != expected + length:
                        raise ValueError("Source Dataset %s has invalid Episode ranges." % source["id"])
                    expected, count = end, count + 1
                    if sampled:
                        episode = pickle.loads(record[4])
                        stats = _decode_variant(episode["stats"]) if "stats" in episode else None
                        for name in sampled:
                            value = np.asarray((stats.get(name) or {}).get("count") if stats is not None
                                               else episode.get("stats/%s/count" % name))
                            if (value.shape != (1,) or not np.issubdtype(value.dtype, np.number)
                                    or not np.isfinite(value[0]) or value[0] <= 0 or value[0] > length
                                    or value[0] != int(value[0])):
                                raise ValueError("Feature %r statistics do not establish Episode coverage." % name)
                            sampled[name] += int(value[0])
        if count != info["total_episodes"] or expected != info["total_frames"]:
            raise ValueError("Source Dataset %s has invalid Episode or frame counts." % source["id"])
        for name, total in sampled.items():
            if summaries[name]["count"] != [total]:
                raise ValueError("Feature %r statistics do not cover every Episode." % name)
        group = _episode_rows(database, ordinal, batch_size)
        stack.callback(group.close)
        groups.append(group)
    return groups


def _episode_rows(database, ordinal, batch_size):
    with closing(database.execute("SELECT payload FROM episodes WHERE source_ordinal = ? ORDER BY episode_index",
                                  (ordinal,))) as cursor:
        for rows in iter(lambda: cursor.fetchmany(batch_size), []):
            for payload, in rows:
                yield pickle.loads(payload)


def _quantiles_from_counts(counts):
    if not counts:
        return {}
    values = sorted(counts)
    ends = np.cumsum([counts[value] for value in values])
    result = {}
    for name in _QUANTILES:
        rank = (ends[-1] - 1) * (int(name[1:]) / 100)
        lower, upper = int(np.floor(rank)), int(np.ceil(rank))
        left, right = (values[np.searchsorted(ends, position, side="right")] for position in (lower, upper))
        result[name] = [left + (right - left) * (rank - lower)]
    return result


def _copy_frames(reader, frame_write, episode_write, frame_schema, episode_schema,
                 sources, episode_groups, task_maps, subtask_maps, merged_id,
                 batch_size, global_stats, chunk_size):
    frame_offset = episode_offset = 0
    files = {"meta": {}, "data": {}, "videos": {}}
    shared_subtask_ids = len(sources) == 1 or all(mapping is not None for mapping in subtask_maps)
    for source, episodes, tasks, subtasks in zip(sources, episode_groups, task_maps, subtask_maps):
        source_info = json.loads(source["info"])
        task_indices = {entry["task"]: entry["task_index"] for entry in source["tasks"]}
        for original in episodes:
            episode = dict(original)
            control_stats = {}
            original_stats = (_decode_variant(original["stats"]) if "stats" in original else {
                name: {quantile: original["stats/%s/%s" % (name, quantile)]
                       for quantile in _QUANTILES if "stats/%s/%s" % (name, quantile) in original}
                for name in _CONTROLS})
            quantile_counts = {name: {} for name, mapping in (("task_index", tasks), ("subtask_index", subtasks))
                               if mapping is not None and any(local != merged for local, merged in mapping.items())
                               and any((original_stats.get(name) or {}).get(quantile) is not None
                                       for quantile in _QUANTILES)}
            allowed_tasks = _episode_task_indices(original["tasks"], task_indices,
                                                  original["episode_index"])
            frame_write.roll_before_group_if_needed(original["length"])
            for begin in range(original["dataset_from_index"], original["dataset_to_index"], batch_size):
                end = min(begin + batch_size, original["dataset_to_index"])
                keys = [(source["id"], index) for index in range(begin, end)]
                batch = _read_frames(reader, keys, frame_schema.names)
                _validate_frame_controls(
                    batch, source_info["fps"], original["episode_index"],
                    original["dataset_from_index"], begin, allowed_tasks,
                    subtasks if "subtask_index" in batch.column_names else None)
                for name in _CONTROLS:
                    if name not in batch.column_names:
                        continue
                    values = batch[name]
                    if name in ("index", "episode_index"):
                        values = pc.add_checked(values, frame_offset if name == "index" else episode_offset)
                    else:
                        mapping = tasks if name == "task_index" else subtasks
                        if mapping is not None:
                            values = pa.array([None if value is None else mapping[value]
                                               for value in values.to_pylist()], type=values.type)
                    batch = batch.set_column(batch.schema.get_field_index(name), batch.schema.field(name), values)
                    nonnull = pc.drop_null(values)
                    if len(nonnull):
                        if name in quantile_counts:
                            counts = quantile_counts[name]
                            for entry in pc.value_counts(nonnull).to_pylist():
                                key = entry["values"]
                                counts[key] = counts.get(key, 0) + entry["counts"]
                        stats = _batch_stats(nonnull.to_numpy())
                        control_stats[name] = (_merge_stats([control_stats[name], stats])
                                               if name in control_stats else stats)
                batch = batch.set_column(batch.schema.get_field_index("dataset_id"),
                                         frame_schema.field("dataset_id"),
                                         pa.array([merged_id] * batch.num_rows, type=pa.string()))
                frame_write.write_arrow(batch)
            episode.update(dataset_id=merged_id,
                           episode_index=original["episode_index"] + episode_offset,
                           dataset_from_index=original["dataset_from_index"] + frame_offset,
                           dataset_to_index=original["dataset_to_index"] + frame_offset)
            for group in files:
                if group not in original:
                    continue
                prefixes = (("episodes/",) if group == "meta" else ("",) if group == "data" else tuple(
                    name + "/" for name in _video_feature_names(source_info)))
                episode[group] = _encode_variant(_file_coordinates(
                    _decode_variant(original[group]), files[group], source["id"], chunk_size, prefixes))
            for name, summary in control_stats.items():
                quantiles = _quantiles_from_counts(quantile_counts.get(name))
                for quantile in _QUANTILES:
                    value = (original_stats.get(name) or {}).get(quantile)
                    if value is None:
                        continue
                    if quantile in quantiles:
                        value = quantiles[quantile]
                    elif name in ("index", "episode_index"):
                        offset = frame_offset if name == "index" else episode_offset
                        value = (np.asarray(value, dtype=np.float64) + offset).tolist()
                    summary[quantile] = value
            if "stats" in original:
                stats = {name: value for name, value in original_stats.items()
                         if name not in _CONTROLS}
                stats.update(control_stats)
                episode["stats"] = _encode_variant(stats)
            else:
                for name, summary in control_stats.items():
                    for stat, value in summary.items():
                        column = "stats/%s/%s" % (name, stat)
                        if column in episode:
                            episode[column] = value
            episode_write.write_arrow(pa.Table.from_pylist([episode], schema=episode_schema))
            for name, stats in control_stats.items():
                if name == "subtask_index" and not shared_subtask_ids:
                    continue
                global_stats[name] = (_merge_stats([global_stats[name], stats])
                                      if name in global_stats else stats)
        frame_offset += source_info["total_frames"]
        episode_offset += source_info["total_episodes"]
    # Quantiles remain reusable when a single source keeps its control IDs.
    if len(sources) == 1:
        original_stats = json.loads(sources[0]["stats"] or "{}")
        mappings = {"task_index": task_maps[0], "subtask_index": subtask_maps[0]}
        for name in _CONTROLS:
            if name not in global_stats or any(local != merged for local, merged in (mappings.get(name) or {}).items()):
                continue
            summary = original_stats.get(name) or {}
            global_stats[name].update({key: summary[key] for key in _QUANTILES
                                       if key in summary})
