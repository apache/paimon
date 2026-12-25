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

"""Export a source Dataset from Paimon to LeRobot v2.0, v2.1, or v3.0."""

import copy
import hashlib
import io
import json
import math
import re
import shutil
import tempfile
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlparse

import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.fs as pafs
import numpy as np

from pypaimon.catalog.catalog_exception import TableNotExistException
from pypaimon.common.file_io import create_temp_path
from pypaimon.data.generic_variant import GenericVariant
from pypaimon.filesystem.caching_file_io import CachingFileIO
from pypaimon.filesystem.local_file_io import FuseLocalFileIO
from pypaimon.filesystem.pyarrow_file_io import LegacyOssDirectoryListingError
from pypaimon.multimodal.lerobot.aggregate import _merge_stats
from pypaimon.multimodal.lerobot.dataset import _component_table, _read_arrow
from pypaimon.multimodal.lerobot.loader import _VIDEO_TIMESTAMP_TOLERANCE
from pypaimon.multimodal.lerobot.metadata import (
    _companion_identifier, _companion_table_identifiers, _dataset_fps,
    _validate_tag_name,
)
from pypaimon.multimodal.blob_read import fetch_blob_bodies, open_blob
from pypaimon.multimodal.lerobot.reader import _PaimonTableFrameReader
from pypaimon.multimodal.table import _target_schema
from pypaimon.table.row.blob import VideoFrameDescriptor


_V2_DATA_PATH = "data/chunk-{episode_chunk:03d}/episode_{episode_index:06d}.parquet"
_V2_VIDEO_PATH = "videos/chunk-{episode_chunk:03d}/{video_key}/episode_{episode_index:06d}.mp4"
_V3_DATA_PATH = "data/chunk-{chunk_index:03d}/file-{file_index:03d}.parquet"
_V3_VIDEO_PATH = "videos/{video_key}/chunk-{chunk_index:03d}/file-{file_index:03d}.mp4"


def export_to_lerobot(connection, table_name, *, output_table,
                      version="v3.0", dataset_id=None, tag_name=None,
                      batch_size=1024):
    """Export one original Dataset; the destination must not already exist.

    The v3 exporter copies each encoded video payload once. The v2 exporter
    writes one exact-frame MP4 per Episode and camera. All video exports require PyAV.
    Both formats preserve source-local frame, Episode, and task indices.
    Task and subtask dictionaries must use IDs contiguous from zero.
    """
    if version not in ("v2.0", "v2.1", "v3.0"):
        raise ValueError("LeRobot export version must be v2.0, v2.1, or v3.0.")
    if isinstance(batch_size, bool) or not isinstance(batch_size, int) \
            or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer.")
    if dataset_id is not None and (not isinstance(dataset_id, str)
                                   or not dataset_id):
        raise ValueError("dataset_id must be a non-empty string.")
    if tag_name is not None:
        _validate_tag_name(tag_name)
    if not isinstance(output_table, str) or not output_table:
        raise ValueError("output_table must name an Object Table.")
    table = connection.catalog.get_table(connection._identifier(output_table))
    from pypaimon.table.object.object_table import ObjectTable
    from pypaimon.table.table_factory import is_rust_table
    if is_rust_table(table):
        from pypaimon_rust import TableType
        if table.table_type is not TableType.OBJECT_TABLE:
            raise ValueError("output_table must name an Object Table.")
    elif not isinstance(table, ObjectTable):
        raise ValueError("output_table must name an Object Table.")
    object_location = table.location()
    parsed = urlparse(object_location)
    if parsed.scheme != "oss" or not parsed.netloc:
        raise ValueError("Object Table output must use OSS storage.")
    catalog = connection.catalog
    try:
        candidate = catalog.get_table(connection._identifier(table_name))
    except TableNotExistException:
        candidate = None
    if candidate is not None and all(
            candidate.options().get(
                "pypaimon.lerobot.%s-table" % name)
            for name in ("datasets", "episodes")):
        raw_frames = connection.get_table(table_name).raw_table
    else:
        frames_name = _companion_identifier(
            connection._identifier(table_name), "_frames")
        raw_frames = connection.get_table(frames_name).raw_table
    identifiers = _companion_table_identifiers(raw_frames)
    read_frames = _component_table(catalog, raw_frames, tag_name)
    datasets = _component_table(
        catalog, catalog.get_table(identifiers["datasets"]), tag_name)
    episodes = _component_table(
        catalog, catalog.get_table(identifiers["episodes"]), tag_name)
    sources = _read_arrow(datasets, _target_schema(datasets).names)
    if dataset_id is None:
        if sources.num_rows != 1:
            raise ValueError(
                "dataset_id is required when the LeRobot group has %d Datasets."
                % sources.num_rows)
        source = sources.to_pylist()[0]
    else:
        selected = [row for row in sources.to_pylist()
                    if row["id"] == dataset_id]
        if len(selected) != 1:
            raise ValueError("LeRobot dataset_id %r was not found." % dataset_id)
        source = selected[0]
    source_id = source["id"]
    if (not isinstance(source_id, str)
            or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", source_id) is None):
        raise ValueError("LeRobot Dataset id is not a safe directory name.")
    target_uri = object_location.rstrip("/") + "/" + source_id
    if _prefix_has_files(table.file_io, target_uri):
        raise FileExistsError(target_uri)
    info = json.loads(source["info"])
    info["fps"] = _dataset_fps(info.get("fps"))
    for kind in ("task", "subtask"):
        vocabulary = source.get(kind + "s")
        if vocabulary is not None and sorted(row[kind + "_index"] for row in vocabulary) != \
                list(range(len(vocabulary))):
            raise ValueError(
                "LeRobot export requires %s IDs contiguous from zero; "
                "sparse IDs are not supported." % kind)
    if any(feature.get("dtype") == "video" for feature in info["features"].values()):
        try:
            __import__("av")
        except ImportError as error:
            raise ImportError("LeRobot video export requires PyAV; install av before exporting.") from error
    source_episodes = _read_source_episodes(episodes, source["id"])
    episode_schema = _target_schema(episodes)
    if len(source_episodes) != info["total_episodes"]:
        raise ValueError("LeRobot Episode count disagrees with Dataset metadata.")
    expected = 0
    for number, episode in enumerate(source_episodes):
        if (episode["episode_index"] != number
                or episode["dataset_from_index"] != expected
                or episode["dataset_to_index"] - expected != episode["length"]):
            raise ValueError("LeRobot source Episode ranges are not contiguous.")
        expected = episode["dataset_to_index"]
    if expected != info["total_frames"]:
        raise ValueError("LeRobot Frame count disagrees with Dataset metadata.")

    stage = None
    reader = None
    try:
        stage = Path(tempfile.mkdtemp(prefix=".lerobot-export-"))
        reader = _PaimonTableFrameReader(
            read_frames, columns=_target_schema(read_frames).names)
        _write_dataset(stage, reader, source, info, source_episodes,
                       episode_schema, version, batch_size)
        reader.close()
        reader = None
        _upload_to_object_table(stage, target_uri, table.file_io)
        return target_uri
    finally:
        if reader is not None:
            reader.close()
        if stage is not None and stage.exists():
            shutil.rmtree(stage)


def _upload_to_object_table(stage, prefix, file_io):
    backend = file_io
    while isinstance(backend, CachingFileIO):
        backend = backend._delegate
    is_fuse = isinstance(backend, FuseLocalFileIO)
    if _prefix_has_files(file_io, prefix):
        raise FileExistsError(prefix)
    info = stage / "meta/info.json"
    uploaded = []
    pending = None
    try:
        for path in sorted(stage.rglob("*")):
            if not path.is_file() or path == info:
                continue
            pending = prefix + "/" + path.relative_to(stage).as_posix()
            _upload_file(path, pending, file_io)
            uploaded.append(pending)
            pending = None
    except BaseException as error:
        if not isinstance(error, FileExistsError):
            _clean_failed_upload(prefix, uploaded + ([pending] if pending else []),
                                 file_io, error)
            if not is_fuse and isinstance(error, Exception):
                raise RuntimeError(
                    "LeRobot export upload result is uncertain at %s; objects "
                    "may still arrive after cleanup. Resolve outstanding uploads "
                    "and confirm meta/info.json is absent before removing this "
                    "Dataset prefix, or use another Object Table." % prefix
                ) from error
        raise
    info_uri = prefix + "/meta/info.json"
    temporary_info = None
    publication_started = False
    try:
        if is_fuse:
            # A FUSE rename may finish after cancellation; track whether it was issued.
            temporary_info = create_temp_path(info_uri)
            with file_io.new_output_stream(temporary_info) as stream:
                stream.write(info.read_bytes())
            publication_started = True
            published = file_io.rename(temporary_info, info_uri)
        else:
            publication_started = True
            published = file_io.try_to_write_atomic(
                info_uri, info.read_text(encoding="utf-8"))
    except BaseException as error:
        # The final response may be lost after a complete object was published.
        try:
            if file_io.exists(info_uri):
                with file_io.new_input_stream(info_uri) as stream:
                    if stream.read() == info.read_bytes():
                        if not isinstance(error, Exception):
                            raise
                        return
                raise RuntimeError(
                    "LeRobot export info.json differs from the attempted "
                    "publication: %s" % info_uri)
        except (OSError, KeyError) as read_error:
            raise RuntimeError(
                "LeRobot export info.json status is uncertain: %s"
                % info_uri) from read_error
        if is_fuse and not publication_started:
            _clean_failed_upload(prefix, uploaded + ([temporary_info] if temporary_info else []),
                                 file_io, error)
            raise
        if not isinstance(error, Exception):
            raise
        # OSS may complete a timed-out PUT after the existence check. Deleting
        # the payload now could leave a published info.json without its data.
        raise RuntimeError(
            "LeRobot export info.json status is uncertain; uploaded files "
            "were retained: %s" % info_uri) from error
    if not published:
        # Read back a marker that may have been published despite the response.
        try:
            if file_io.exists(info_uri):
                with file_io.new_input_stream(info_uri) as stream:
                    if stream.read() == info.read_bytes():
                        return
                raise RuntimeError(
                    "LeRobot export info.json differs from the attempted "
                    "publication: %s" % info_uri)
        except (OSError, KeyError) as read_error:
            raise RuntimeError(
                "LeRobot export info.json status is uncertain: %s"
                % info_uri) from read_error
        error = OSError("LeRobot export could not publish info.json: %s" % info_uri)
        # An OSS/FUSE rename can complete after a false response. Retain both
        # its source marker and the payload until the outcome is resolved.
        raise RuntimeError(
            "LeRobot export info.json status is uncertain; uploaded files "
            "were retained: %s" % info_uri) from error


def _clean_failed_upload(prefix, uris, file_io, error):
    try:
        info_uri = prefix + "/meta/info.json"
        if file_io.exists(info_uri):
            return
        for uri in reversed(uris):
            if file_io.exists(info_uri):
                return
            file_io.delete(uri)
        parents = set()
        for uri in uris:
            parent = uri.rsplit("/", 1)[0]
            while parent.startswith(prefix):
                parents.add(parent)
                if parent == prefix:
                    break
                parent = parent.rsplit("/", 1)[0]
        for parent in sorted(parents, key=len, reverse=True):
            try:
                file_io.delete(parent)
            except OSError:
                pass
        cleaned = not any(file_io.exists(uri) for uri in uris)
    except Exception:
        cleaned = False
    if not cleaned:
        raise RuntimeError(
            "LeRobot export upload failed and could not clean up its files in %s"
            % prefix) from error


def _prefix_has_files(file_io, prefix):
    # Empty directories are retryable unless they occupy the publication marker.
    if file_io.exists(prefix + "/meta/info.json"):
        return True
    exists = file_io.exists(prefix)
    pending = [prefix]
    while pending:
        path = pending.pop()
        try:
            entries = file_io.list_status(path)
        except LegacyOssDirectoryListingError:
            # Old OSS backends cannot list directories; an existing prefix
            # must still be treated as occupied.
            if exists:
                return True
            raise
        for entry in entries:
            if getattr(entry, "type", None) == pafs.FileType.Directory:
                if entry.path == path:
                    return True
                pending.append(entry.path)
            else:
                return True
    return False


def _upload_file(path, uri, file_io):
    if file_io.exists(uri):
        raise FileExistsError(uri)
    with path.open("rb") as source, file_io.new_output_stream(uri) as target:
        shutil.copyfileobj(source, target, length=1024 * 1024)


def _read_source_episodes(table, dataset_id):
    builder = table.new_read_builder()
    predicate = builder.new_predicate_builder().equal("dataset_id", dataset_id)
    builder.with_filter(predicate)
    plan = builder.new_scan().plan()
    rows = builder.new_read().to_arrow(plan.splits()).to_pylist()
    schema = _target_schema(table)
    variant_groups = {
        field.name for field in schema
        if (field.metadata or {}).get(b"description") ==
        b"pypaimon.lerobot.episode-variant-group"
    }
    result = []
    for row in rows:
        if row["dataset_id"] != dataset_id:
            continue
        original = {key: value for key, value in row.items()
                    if key not in ("dataset_id", "meta", "data", "videos", "stats")
                    and key not in variant_groups}
        for group in ("meta", "data", "videos", "stats"):
            if group not in schema.names:
                continue
            value = GenericVariant.from_arrow_struct(row[group]).to_python()
            if group == "stats":
                for feature, statistics in value.items():
                    for name, item in statistics.items():
                        original["stats/%s/%s" % (feature, name)] = item
            else:
                original.update({group + "/" + key: item
                                 for key, item in value.items()})
        for group in variant_groups:
            if row[group] is not None:
                original.update({group + "/" + key: item
                                 for key, item in GenericVariant.from_arrow_struct(
                                     row[group]).to_python().items()})
        result.append(original)
    return sorted(result, key=lambda row: row["episode_index"])


def _write_dataset(stage, reader, source, info, episodes, episode_schema,
                   version, batch_size):
    video_keys = [name for name, feature in info["features"].items()
                  if feature.get("dtype") == "video"]
    image_keys = [name for name, feature in info["features"].items()
                  if feature.get("dtype") == "image"]
    frame_columns = list(info["features"])
    columns = ["dataset_id"] + frame_columns
    physical_schema = _target_schema(reader._table)
    frame_schema = pa.schema([
        pa.field(name, pa.struct([
            pa.field("bytes", pa.binary()), pa.field("path", pa.string())]))
        if name in image_keys else physical_schema.field(name)
        for name in frame_columns if name not in video_keys
    ], metadata=({b"huggingface": json.dumps({"info": {"features": {
        name: {"_type": "Image"} for name in image_keys}}}).encode("utf-8")}
        if image_keys else None))
    (stage / "meta").mkdir()
    source_identity = {key: value for key, value in source.items()
                       if key not in ("info", "tasks", "subtasks", "stats")}
    (stage / "meta/paimon_source.json").write_text(
        json.dumps(source_identity, ensure_ascii=False), encoding="utf-8")
    tasks = sorted(source["tasks"], key=lambda row: row["task_index"])
    subtasks = source["subtasks"]
    if version == "v3.0":
        _write_v3_vocabulary(stage, "task", tasks)
        if subtasks is not None:
            _write_v3_vocabulary(stage, "subtask", subtasks)
    else:
        _write_jsonl(stage / "meta/tasks.jsonl", tasks)
        if subtasks is not None:
            _write_jsonl(stage / "meta/subtasks.jsonl", subtasks)
    if source["stats"] is not None:
        (stage / "meta/stats.json").write_text(source["stats"], encoding="utf-8")

    output_info = copy.deepcopy(info)
    output_info.setdefault("robot_type", None)
    if version.startswith("v2."):
        for key in video_keys:
            feature = info["features"][key]
            for details in (feature, feature.get("info"),
                            feature.get("video_info")):
                if isinstance(details, dict) and any(details.get(marker) for marker in (
                        "is_depth_map", "video.is_depth_map", "has_audio",
                        "video.has_audio")):
                    raise ValueError(
                        "LeRobot v2 export supports RGB video without audio; "
                        "%s has depth or audio." % key)
        output_info.update(
            codebase_version=version, chunks_size=1000,
            total_chunks=(len(episodes) + 999) // 1000,
            total_videos=len(episodes) * len(video_keys),
            data_path=_V2_DATA_PATH,
            video_path=_V2_VIDEO_PATH if video_keys else None)
        for key in video_keys:
            feature = output_info["features"][key]
            if not any(isinstance(feature.get(name), dict)
                       for name in ("info", "video_info")):
                feature["info"] = {}
            for name in ("info", "video_info"):
                details = feature.get(name)
                if not isinstance(details, dict):
                    continue
                details.update({"video.codec": "h264",
                                "video.fps": info["fps"],
                                "has_audio": False})
                for stale in ("video.gop_size", "video.bit_rate",
                              "video.extra_options", "video.video_backend"):
                    details.pop(stale, None)
                if "video.has_audio" in details:
                    details["video.has_audio"] = False
                if "video.encoder" in details:
                    details["video.encoder"] = "libx264"
                if "video.crf" in details:
                    details["video.crf"] = 18
    else:
        output_info.setdefault("chunks_size", 1000)
        output_info.setdefault("data_files_size_in_mb", 100)
        output_info.setdefault("video_files_size_in_mb", 200)
        output_info["data_path"] = _V3_DATA_PATH
        output_info["video_path"] = _V3_VIDEO_PATH if video_keys else None
        for episode in episodes:
            episode.setdefault("data/chunk_index", episode["episode_index"] // 1000)
            episode.setdefault("data/file_index", 0)
            episode.setdefault("meta/episodes/chunk_index", episode["episode_index"] // 1000)
            episode.setdefault("meta/episodes/file_index", 0)
    parquet_writer = None
    current_data_file = None
    written_data_files = set()
    v3_video_files = {}
    v3_video_times = {}
    episode_stats = []
    source_stats = json.loads(source["stats"]) if source["stats"] else {}
    v20_video_stats = {
        name: _RunningImageStats() for name in video_keys
    } if version == "v2.0" else {}
    v20_samples = set(np.round(np.linspace(
        0, info["total_frames"] - 1, _image_sample_count(info["total_frames"])
    )).astype(int)) if v20_video_stats else set()
    encoded_video_formats = {}
    video_decoders = {}
    source_video_cache = stage / ".source-videos"
    try:
        for episode in episodes:
            episode_index = episode["episode_index"]
            begin, end = episode["dataset_from_index"], episode["dataset_to_index"]
            existing_stats = _episode_stats(episode) if version.startswith("v2.") else {}
            stats_names = set(info["features"]) | set(source_stats) | set(existing_stats)
            if version == "v2.0":
                stats_names = {name for name in stats_names if _needs_episode_stats(source_stats, name)}
            missing_stats = {
                name: _RunningStats() for name in stats_names
                if _needs_episode_stats(existing_stats, name)
                and name in frame_schema.names and name in info["features"]
                and info["features"][name]["dtype"].startswith(
                    ("float", "int", "uint", "bool"))
            } if version.startswith("v2.") else {}
            missing_image_stats = {
                name: _RunningImageStats() for name in stats_names
                if _needs_episode_stats(existing_stats, name) and name in image_keys
            } if version.startswith("v2.") else {}
            video_stats = {
                name: _RunningImageStats() for name in stats_names
                if name in video_keys
            } if version == "v2.1" else {}
            media_samples = set(np.round(np.linspace(
                0, end - begin - 1, _image_sample_count(end - begin)
            )).astype(int)) if missing_image_stats or video_stats else set()
            v20_episode_samples = {index - begin for index in v20_samples
                                   if begin <= index < end}
            if version.startswith("v2."):
                data_path = stage / _V2_DATA_PATH.format(
                    episode_chunk=episode_index // 1000,
                    episode_index=episode_index)
            else:
                data_path = _safe_path(stage, output_info["data_path"].format(
                    chunk_index=episode["data/chunk_index"],
                    file_index=episode["data/file_index"]))
            data_path.parent.mkdir(parents=True, exist_ok=True)
            if data_path != current_data_file:
                if parquet_writer is not None:
                    parquet_writer.close()
                if data_path in written_data_files:
                    raise ValueError("LeRobot source data files are not Episode ordered.")
                written_data_files.add(data_path)
                current_data_file = data_path
                parquet_writer = None
            video_frames = {key: [] for key in video_keys}
            frame_timestamps = []
            for offset in range(begin, end, batch_size):
                indices = list(range(offset, min(offset + batch_size, end)))
                table = reader.read_keys(
                    [(source["id"], index) for index in indices], columns)
                if table.num_rows != len(indices):
                    raise ValueError("LeRobot source Frame range is incomplete.")
                table = table.sort_by("index")
                rows = table.to_pylist()
                if [row["index"] for row in rows] != indices \
                        or any(row["dataset_id"] != source["id"]
                               or row["episode_index"] != episode_index
                               for row in rows):
                    raise ValueError("LeRobot source Frame keys are inconsistent.")
                for name, stats in missing_stats.items():
                    stats.update([row[name] for row in rows])
                if image_keys:
                    images = fetch_blob_bodies(
                        reader._table, {k: [row[k] for row in rows] for k in image_keys}, image_keys, 4)
                for position, row in enumerate(rows):
                    frame_timestamps.append(row["timestamp"])
                    del row["dataset_id"]
                    for key in video_keys:
                        video_frames[key].append(
                            VideoFrameDescriptor.deserialize(row.pop(key)))
                    for key in image_keys:
                        row[key] = {"bytes": images[key][position],
                                    "path": None}
                        if key in missing_image_stats \
                                and row["index"] - begin in media_samples:
                            missing_image_stats[key].update(row[key]["bytes"])
                batch = pa.Table.from_pylist(rows, schema=frame_schema)
                if parquet_writer is None:
                    parquet_writer = pq.ParquetWriter(data_path, batch.schema)
                parquet_writer.write_table(batch)

            for key in video_keys:
                descriptors = video_frames[key]
                if not descriptors or any(
                        item.payload_descriptor != descriptors[0].payload_descriptor
                        for item in descriptors):
                    raise ValueError("LeRobot Episode video payload changes within an Episode.")
                if version.startswith("v2."):
                    video_path = _safe_path(stage, _V2_VIDEO_PATH.format(
                        episode_chunk=episode_index // 1000,
                        episode_index=episode_index, video_key=key))
                    payload = descriptors[0].payload_descriptor
                    cached = source_video_cache / hashlib.sha256(
                        (payload.uri + "\0" + str(payload.offset) + "\0" +
                         str(payload.length)).encode("utf-8")).hexdigest()
                    if not cached.exists():
                        _copy_video(reader._table, payload, cached)
                    pixel_format = _encode_episode_video(
                        cached, video_path, descriptors, info["fps"],
                        (video_stats.get(key) if version == "v2.1"
                         else v20_video_stats.get(key)),
                        (media_samples if version == "v2.1"
                         else v20_episode_samples),
                        video_decoders.setdefault(key, _EpisodeVideoDecoder()))
                    if key in encoded_video_formats \
                            and encoded_video_formats[key] != pixel_format:
                        raise ValueError(
                            "LeRobot video pixel format changes between Episodes: %s"
                            % key)
                    encoded_video_formats[key] = pixel_format
                else:
                    payload = descriptors[0].payload_descriptor
                    identity = (payload.uri, payload.offset, payload.length)
                    key_files = v3_video_files.setdefault(key, {})
                    if identity not in key_files:
                        chunk_index, file_index = divmod(
                            len(key_files), output_info["chunks_size"])
                        video_path = _safe_path(stage, output_info["video_path"].format(
                            video_key=key, chunk_index=chunk_index,
                            file_index=file_index))
                        _copy_video(reader._table, payload, video_path)
                        key_files[identity] = (chunk_index, file_index, video_path)
                    chunk_index, file_index, video_path = key_files[identity]
                    prefix = "videos/%s/" % key
                    original_offset = episode.get(prefix + "from_timestamp")
                    episode[prefix + "chunk_index"] = chunk_index
                    episode[prefix + "file_index"] = file_index
                    if identity not in v3_video_times:
                        v3_video_times[identity] = _video_frame_times(video_path)
                    start = _video_episode_offset(
                        v3_video_times[identity], descriptors,
                        frame_timestamps, original_offset,
                        frame_schema.field("timestamp").type)
                    episode[prefix + "from_timestamp"] = start
                    episode[prefix + "to_timestamp"] = start + len(descriptors) / info["fps"]
            if version.startswith("v2."):
                for group in (missing_stats, missing_image_stats):
                    for name, computed in group.items():
                        if not computed.count:
                            existing_stats.pop(name, None)
                            continue
                        current = existing_stats.setdefault(name, {})
                        for key, value in computed.result().items():
                            if current.get(key) is None:
                                current[key] = value
                # Video is re-encoded; original per-Episode values describe
                # the source MP4 rather than the exported video.
                for name, computed in video_stats.items():
                    existing_stats[name] = computed.result()
                episode_stats.append({"episode_index": episode_index,
                                      "stats": existing_stats})
        if parquet_writer is not None:
            parquet_writer.close()
            parquet_writer = None
        if version == "v3.0":
            _write_v3_episodes(stage, episodes, episode_schema)
            if "total_videos" in output_info:
                output_info["total_videos"] = sum(
                    len(files) for files in v3_video_files.values())
        else:
            if version == "v2.0":
                names = set(source_stats).union(*(episode["stats"] for episode in episode_stats))
                for name in names - set(video_keys):
                    if _needs_episode_stats(source_stats, name):
                        parts = [episode["stats"][name] for episode in episode_stats
                                 if not _needs_episode_stats(episode["stats"], name)]
                        if parts:
                            source_stats[name] = dict(source_stats.get(name) or {}, **_merge_stats(parts))
                        else:
                            source_stats.pop(name, None)
            if version == "v2.0" and v20_video_stats:
                for name, computed in v20_video_stats.items():
                    source_stats[name] = computed.result()
            elif version == "v2.1":
                for name in video_keys:
                    parts = [episode["stats"][name] for episode in episode_stats
                             if name in episode["stats"]]
                    if parts:
                        source_stats[name] = _merge_stats(parts)
            if source["stats"] is not None or version == "v2.0":
                (stage / "meta/stats.json").write_text(
                    json.dumps(source_stats, ensure_ascii=False), encoding="utf-8")
            for key, pixel_format in encoded_video_formats.items():
                feature = output_info["features"][key]
                for name in ("info", "video_info"):
                    details = feature.get(name)
                    if isinstance(details, dict):
                        details["video.pix_fmt"] = pixel_format
            _write_jsonl(stage / "meta/episodes.jsonl", [
                {key: episode[key] for key in ("episode_index", "tasks", "length")}
                for episode in episodes])
            if version == "v2.1":
                _write_jsonl(stage / "meta/episodes_stats.jsonl", episode_stats)
        (stage / "meta/info.json").write_text(
            json.dumps(output_info, ensure_ascii=False), encoding="utf-8")
    finally:
        try:
            if parquet_writer is not None:
                parquet_writer.close()
        finally:
            for decoder in video_decoders.values():
                decoder.close()
        if source_video_cache.exists():
            shutil.rmtree(source_video_cache)


def _write_v3_vocabulary(stage, singular, rows):
    import pandas as pd

    index = singular + "_index"
    frame = pd.DataFrame(rows, columns=[index, singular]).set_index(singular)
    pq.write_table(pa.Table.from_pandas(frame),
                   stage / ("meta/%ss.parquet" % singular))


def _write_v3_episodes(stage, episodes, source_schema=None):
    if not episodes:
        return
    names = list(dict.fromkeys(key for episode in episodes for key in episode))

    def chunk_rows(begin):
        rows = []
        for episode in episodes[begin:begin + 1000]:
            row = {key: episode.get(key) for key in names}
            if "meta/episodes/chunk_index" in row:
                row["meta/episodes/chunk_index"] = begin // 1000
            if "meta/episodes/file_index" in row:
                row["meta/episodes/file_index"] = 0
            rows.append(row)
        return rows

    preserved = {field.name: field for field in source_schema or []
                 if field.name in names}
    unsigned = {
        name: pa.field(name, _arrow_type_with_uint64(
            [episode.get(name) for episode in episodes]))
        for name in names if name not in preserved and any(
            _contains_decimal(episode.get(name)) for episode in episodes)
    }
    for episode in episodes:
        for name in unsigned:
            if episode.get(name) is not None:
                episode[name] = _restore_variant_integer(episode[name])
    inferred_names = [name for name in names
                      if name not in preserved and name not in unsigned]
    inferred = pa.unify_schemas([
        pa.Table.from_pylist([
            {name: row[name] for name in inferred_names}
            for row in chunk_rows(begin)]).schema
        for begin in range(0, len(episodes), 1000)
    ])
    schema = pa.schema([preserved.get(name) or unsigned.get(name)
                        or inferred.field(name)
                        for name in names])
    for begin in range(0, len(episodes), 1000):
        path = stage / ("meta/episodes/chunk-%03d/file-000.parquet" %
                        (begin // 1000))
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(chunk_rows(begin), schema=schema),
                       path)


def _contains_decimal(value):
    if isinstance(value, Decimal):
        return True
    if isinstance(value, dict):
        return any(_contains_decimal(item) for item in value.values())
    if isinstance(value, list):
        return any(_contains_decimal(item) for item in value)
    return False


def _arrow_type_with_uint64(values):
    present = [value for value in values if value is not None]
    if any(isinstance(value, Decimal) for value in present):
        if any(isinstance(value, bool) or not isinstance(value, (int, Decimal))
               or value != int(value) or not 0 <= value < (1 << 64)
               for value in present):
            raise ValueError("LeRobot Episode extension has invalid uint64 values.")
        return pa.uint64()
    if any(isinstance(value, list) for value in present):
        if not all(isinstance(value, list) for value in present):
            raise ValueError("LeRobot Episode extension has mixed list values.")
        return pa.list_(_arrow_type_with_uint64([
            item for value in present for item in value]))
    if any(isinstance(value, dict) for value in present):
        if not all(isinstance(value, dict) for value in present):
            raise ValueError("LeRobot Episode extension has mixed object values.")
        names = list(dict.fromkeys(key for value in present for key in value))
        return pa.struct([
            pa.field(name, _arrow_type_with_uint64([
                value.get(name) for value in present])) for name in names])
    return pa.array(values).type


def _restore_variant_integer(value):
    if isinstance(value, Decimal):
        return int(value)
    if isinstance(value, dict):
        return {key: _restore_variant_integer(item)
                for key, item in value.items()}
    if isinstance(value, list):
        return [_restore_variant_integer(item) for item in value]
    return value


def _safe_path(root, relative):
    root = root.resolve()
    path = (root / relative).resolve()
    try:
        path.relative_to(root)
    except ValueError:
        raise ValueError(
            "LeRobot metadata path escapes the output directory.") from None
    return path


def _episode_stats(episode):
    stats = {}
    for key, value in episode.items():
        if key.startswith("stats/") and value is not None:
            feature, name = key[6:].rsplit("/", 1)
            stats.setdefault(feature, {})[name] = value
    return stats


def _needs_episode_stats(existing, feature):
    statistics = existing.get(feature) or {}
    return any(statistics.get(key) is None
               for key in ("min", "max", "mean", "std", "count"))


class _RunningStats:
    def __init__(self):
        self.count = 0
        self.minimum = None
        self.maximum = None
        self.mean = None
        self.m2 = None

    def update(self, values):
        values = [value for value in values if value is not None]
        if not values:
            return
        batch = np.asarray(values)
        if batch.ndim == 1:
            batch = batch[:, None]
        count = len(batch)
        minimum = batch.min(axis=0)
        maximum = batch.max(axis=0)
        numeric = batch.astype(np.float64)
        mean = numeric.mean(axis=0)
        m2 = ((numeric - mean) ** 2).sum(axis=0)
        if self.count:
            delta = mean - self.mean
            total = self.count + count
            m2 += self.m2 + delta ** 2 * self.count * count / total
            mean = self.mean + delta * count / total
            minimum = np.minimum(self.minimum, minimum)
            maximum = np.maximum(self.maximum, maximum)
        self.count += count
        self.minimum, self.maximum, self.mean, self.m2 = (
            minimum, maximum, mean, m2)

    def result(self):
        return {"min": self.minimum.tolist(), "max": self.maximum.tolist(),
                "mean": self.mean.tolist(),
                "std": np.sqrt(np.maximum(self.m2 / self.count, 0)).tolist(),
                "count": [self.count]}


def _image_sample_count(length):
    return min(length, max(100, min(int(length ** 0.75), 10000)))


class _RunningImageStats:
    def __init__(self):
        self.count = 0
        self.pixels = 0
        self.minimum = np.full(3, np.inf)
        self.maximum = np.full(3, -np.inf)
        self.total = np.zeros(3)
        self.squares = np.zeros(3)

    def update(self, payload):
        try:
            from PIL import Image
        except ImportError as error:
            raise ImportError("LeRobot image statistics require Pillow.") from error
        with Image.open(io.BytesIO(payload)) as image:
            pixels = np.asarray(image.convert("RGB"), dtype=np.uint8)
        self.update_pixels(pixels)

    def update_pixels(self, pixels):
        height, width = pixels.shape[:2]
        if max(height, width) >= 300:
            step = int(max(height, width) / 150)
            pixels = pixels[::step, ::step]
        channels = pixels.reshape(-1, 3).astype(np.float64)
        self.minimum = np.minimum(self.minimum, channels.min(axis=0))
        self.maximum = np.maximum(self.maximum, channels.max(axis=0))
        self.total += channels.sum(axis=0)
        self.squares += (channels ** 2).sum(axis=0)
        self.pixels += len(channels)
        self.count += 1

    def result(self):
        mean = self.total / self.pixels
        variance = np.maximum(self.squares / self.pixels - mean ** 2, 0)

        def channel_values(values):
            return values.reshape(3, 1, 1).tolist()
        return {"min": channel_values(self.minimum / 255),
                "max": channel_values(self.maximum / 255),
                "mean": channel_values(mean / 255),
                "std": channel_values(np.sqrt(variance) / 255),
                "count": [self.count]}


def _write_jsonl(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as stream:
        for row in rows:
            stream.write(json.dumps(row, ensure_ascii=False) + "\n")


def _copy_video(table, descriptor, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open_blob(table, descriptor) as source, path.open("wb") as target:
        shutil.copyfileobj(source, target, length=1024 * 1024)


def _video_frame_times(path):
    import av

    with av.open(str(path)) as container:
        return [float(frame.pts * frame.time_base)
                for frame in container.decode(video=0)]


def _video_episode_offset(times, descriptors, timestamps, original, timestamp_type):
    if len(descriptors) != len(timestamps) or any(
            item.frame_index < 0 or item.frame_index >= len(times)
            for item in descriptors):
        raise ValueError("LeRobot video descriptor points beyond the MP4 frames.")

    def matches(offset):
        return offset >= 0 and all(math.isclose(
            float(timestamp),
            float(pa.scalar(times[item.frame_index] - offset,
                            type=timestamp_type).as_py()),
            rel_tol=0.0, abs_tol=_VIDEO_TIMESTAMP_TOLERANCE)
            for item, timestamp in zip(descriptors, timestamps))

    if original is not None and matches(float(original)):
        return float(original)
    offsets = [times[item.frame_index] - float(timestamp)
               for item, timestamp in zip(descriptors, timestamps)]
    candidate = max(0.0, (min(offsets) + max(offsets)) / 2)
    if not matches(candidate):
        raise ValueError("LeRobot stored video frames have no common Episode offset.")
    return candidate


class _EpisodeVideoDecoder:
    """Keep one sequential decoder per camera across adjacent Episodes."""

    def __init__(self):
        self.source = None
        self.path = None
        self.ordinal = -1
        self.frame = None

    def prepare(self, path, first):
        if self.path == path and first >= self.ordinal:
            return
        self.close()
        import av

        self.source = av.open(str(path))
        if self.source.streams.audio:
            self.close()
            raise ValueError(
                "LeRobot v2 export does not support audio tracks in the source MP4.")
        self.path = path
        self.frames = iter(self.source.decode(video=0))

    def read(self, index):
        while self.ordinal < index:
            try:
                self.frame = next(self.frames)
            except StopIteration as error:
                raise ValueError(
                    "LeRobot video descriptor points beyond the MP4 frames.") from error
            self.ordinal += 1
        return self.frame

    def close(self):
        if self.source is not None:
            self.source.close()
        self.source = self.path = self.frame = None
        self.frames = None
        self.ordinal = -1


def _encode_episode_video(source_path, output_path, descriptors, fps,
                          statistics=None, sample_indices=(), decoder=None):
    try:
        import av
    except ImportError as error:
        raise ImportError("LeRobot v2 video export requires PyAV.") from error

    wanted = [item.frame_index for item in descriptors]
    if not wanted or wanted != sorted(wanted) or wanted[0] < 0:
        raise ValueError("LeRobot Episode video frames are not ordered.")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    own_decoder = decoder is None
    decoder = decoder or _EpisodeVideoDecoder()
    try:
        decoder.prepare(source_path, wanted[0])
        video = decoder.source.streams.video[0]
        with av.open(str(output_path), mode="w", format="mp4") as target:
            stream = target.add_stream("libx264", rate=fps)
            stream.width, stream.height = video.width, video.height
            pixel_format = ("yuv420p" if video.width % 2 == 0
                            and video.height % 2 == 0 else "yuv444p")
            stream.pix_fmt = pixel_format
            stream.options = {"crf": "18", "threads": "4"}
            for position, index in enumerate(wanted):
                pixels = decoder.read(index).to_ndarray(format="rgb24")
                encoded = av.VideoFrame.from_ndarray(pixels, format="rgb24")
                encoded.pts = position
                for packet in stream.encode(encoded):
                    target.mux(packet)
            for packet in stream.encode():
                target.mux(packet)
    finally:
        if own_decoder:
            decoder.close()
    if statistics is not None:
        # The encoder may change pixels (notably yuv444p to yuv420p). LeRobot
        # will normalize decoded output frames, so sample those same pixels.
        with av.open(str(output_path)) as exported:
            for index, frame in enumerate(exported.decode(video=0)):
                if index in sample_indices:
                    statistics.update_pixels(frame.to_ndarray(format="rgb24"))
    return pixel_format
