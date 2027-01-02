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

"""LeRobot-compatible capture writer for multimodal Paimon tables."""

import copy
import io
import json
import uuid
from contextlib import ExitStack
from typing import Mapping, Optional, Sequence

import numpy as np
import pyarrow as pa
from packaging.version import Version

from pypaimon.common.read_support import managed_arrow_reader
from pypaimon.catalog.catalog_utils import get_table_if_exists
from pypaimon.schema.arrow_schema import arrow_schemas_compatible
from pypaimon.multimodal.arrow_utils import strict_arrow_table
from pypaimon.write.commit_callback import SnapshotIdRecorder
from pypaimon.multimodal.lerobot.aggregate import (
    _DATASETS_SCHEMA, _READ_CONTROL_STATS_COLUMN, _READ_CONTROL_STATS_DESCRIPTION,
    _next_dataset_uuid,
)
from pypaimon.multimodal.lerobot.metadata import (
    _COMPANION_OPTION_KEYS,
    _EMPTY_EPISODES_SCHEMA,
    _companion_table_identifiers,
    _managed_table_options,
    _json_value,
    _overwrite_arrow,
    _plan_metadata_tables,
    _prepare_metadata_tables,
)
from pypaimon.multimodal.lerobot.loader import (
    _encode_media_frame,
    _normalize_value,
    _safe_array,
    _value_shape,
)
from pypaimon.multimodal.lerobot.schema import (
    _feature_shape,
    _schema_from_info,
    _validate_lerobot_schema,
    _validate_v3_required_features,
    _video_feature_names,
)
from pypaimon.multimodal.table import _target_schema


_DEFAULT_FEATURES = {
    "timestamp": {"dtype": "float32", "shape": (1,), "names": None},
    "frame_index": {"dtype": "int64", "shape": (1,), "names": None},
    "episode_index": {"dtype": "int64", "shape": (1,), "names": None},
    "index": {"dtype": "int64", "shape": (1,), "names": None},
    "task_index": {"dtype": "int64", "shape": (1,), "names": None},
}
_STATE_PREFIX = "pypaimon.lerobot."
_STATE_VERSION = _STATE_PREFIX + "state-version"
_STATE_VERSION_VALUE = "1"
_NEXT_INDEX = _STATE_PREFIX + "next-index"
_NEXT_EPISODE_INDEX = _STATE_PREFIX + "next-episode-index"
_STATS_CONVENTION = _STATE_PREFIX + "stats-convention"
_WRITER_FORMAT_COLUMN = "writer_format_version"
_WRITER_FORMAT_DESCRIPTION = "pypaimon.lerobot.writer-format-version"
# Older writers require this nullable column to resume unversioned recordings.
_LEGACY_DATASETS_SCHEMA = _DATASETS_SCHEMA.append(pa.field(
    _READ_CONTROL_STATS_COLUMN, pa.string(),
    metadata={b"description": _READ_CONTROL_STATS_DESCRIPTION.encode("utf-8")}))
_WRITER_FORMAT_FIELD = pa.field(
    _WRITER_FORMAT_COLUMN, pa.int32(),
    metadata={b"description": _WRITER_FORMAT_DESCRIPTION.encode("utf-8")})
_WRITER_DATASETS_SCHEMA = _DATASETS_SCHEMA.append(_WRITER_FORMAT_FIELD)
_STAT_NAMES = (
    "min", "max", "mean", "std", "count",
    "q01", "q10", "q50", "q90", "q99",
)
_INTEGER_DTYPES = {
    "int8", "int16", "int32", "int64", "uint8", "uint16", "uint32",
}
_EPISODE_STATE_COLUMNS = list(_EMPTY_EPISODES_SCHEMA.names) + [
    "stats/index/count", "dataset_id",
]


def _read_arrow(table, projection=None):
    builder = table.new_read_builder()
    if projection is not None:
        builder = builder.with_projection(projection)
    return builder.new_read().to_arrow(builder.new_scan().plan())


def _lerobot_stats_functions():
    try:
        from lerobot.datasets.compute_stats import (
            aggregate_stats,
            auto_downsample_height_width,
            compute_episode_stats,
            get_feature_stats,
            sample_indices,
        )
    except ImportError as error:
        raise ImportError(
            "PaimonLeRobotWriter statistics require LeRobot; install "
            "'pypaimon[lerobot]'.") from error
    return (aggregate_stats, auto_downsample_height_width,
            compute_episode_stats, get_feature_stats, sample_indices)


def _stats_convention():
    from lerobot import __version__
    # 0.4/0.6 share sampled-image counts and weighted quantiles.
    return "0.7" if Version(__version__) >= Version("0.7") else "0.4"


def _nested_list_type(value_type, depth):
    for _ in range(depth):
        value_type = pa.list_(value_type)
    return value_type


def _episode_schema(features):
    fields = list(_EMPTY_EPISODES_SCHEMA)
    for name, feature in features.items():
        dtype = str(feature.get("dtype", ""))
        if dtype == "string":
            continue
        feature_shape = _feature_shape(feature, name)
        for stat in _STAT_NAMES:
            if stat == "count":
                value_type = pa.int64()
                depth = 1
            elif dtype == "image":
                value_type = pa.float64()
                depth = 3
            elif stat in ("min", "max") and dtype in _INTEGER_DTYPES:
                value_type = pa.int64()
            elif stat in ("min", "max") and dtype in ("bool", "boolean"):
                value_type = pa.bool_()
            else:
                value_type = pa.float64()
            if stat != "count" and dtype != "image":
                depth = max(1, len(feature_shape))
            fields.append(pa.field(
                "stats/%s/%s" % (name, stat),
                _nested_list_type(value_type, depth),
                nullable=False,
            ))
    return pa.schema(fields)


def _image_stats(values):
    try:
        from PIL import Image
    except ImportError as error:
        raise ImportError(
            "PaimonLeRobotWriter image statistics require Pillow from "
            "'pypaimon[lerobot]'.") from error
    (_, downsample, _, get_feature_stats,
     sample_indices) = _lerobot_stats_functions()
    images = []
    for index in sample_indices(len(values)):
        with Image.open(io.BytesIO(values[index])) as image:
            array = np.asarray(image.convert("RGB"), dtype=np.uint8)
        images.append(downsample(np.transpose(array, (2, 0, 1))))
    stats = get_feature_stats(
        np.stack(images), axis=(0, 2, 3), keepdims=True)
    # LeRobot 0.7 weights sampled image estimates by the full episode length.
    if _stats_convention() == "0.7":
        stats["count"] = np.array([len(values)], dtype=np.int64)
    return {
        name: value if name == "count" else np.squeeze(
            value / 255.0, axis=0)
        for name, value in stats.items()
    }


def _compute_stats(episode, features):
    _, _, compute_episode_stats, _, _ = \
        _lerobot_stats_functions()
    data = {}
    numeric_features = {}
    reshaped_features = {}
    result = {}
    for name, feature in features.items():
        dtype = str(feature.get("dtype", ""))
        values = episode.column(name).to_pylist()
        if dtype == "image":
            result[name] = _image_stats(values)
        else:
            numeric_features[name] = feature
            array = (
                values if dtype == "string" else np.asarray(
                    values,
                    dtype=np.dtype("bool" if dtype == "boolean" else dtype),
                )
            )
            if dtype != "string" and array.ndim > 2:
                # Keep higher-rank stats stable across one- and multi-frame
                # episodes while delegating the calculation to LeRobot.
                reshaped_features[name] = array.shape[1:]
                array = array.reshape(array.shape[0], -1)
            data[name] = array
    numeric_stats = compute_episode_stats(data, numeric_features)
    # Preserve exact extrema when LeRobot promotes integer and bool samples.
    for name, feature in numeric_features.items():
        dtype = feature.get("dtype")
        if dtype in _INTEGER_DTYPES or dtype in ("bool", "boolean"):
            values = data[name]
            numeric_stats[name]["min"] = np.min(
                values, axis=0, keepdims=values.ndim == 1)
            numeric_stats[name]["max"] = np.max(
                values, axis=0, keepdims=values.ndim == 1)
    for name, shape in reshaped_features.items():
        numeric_stats[name] = {
            stat: value if stat == "count" else value.reshape(shape)
            for stat, value in numeric_stats[name].items()
        }
    result.update(numeric_stats)
    return result


def _aggregate_stats(stats_list, features):
    aggregate_stats = _lerobot_stats_functions()[0]
    result = {}
    for name, feature in features.items():
        if feature.get("dtype") == "string":
            continue
        key = "image" if feature.get("dtype") == "image" else "feature"
        result[name] = aggregate_stats([
            {key: stats[name]} for stats in stats_list
        ])[key]
    return result


def _validate_subtasks(subtasks, has_feature):
    if subtasks is None:
        return None
    if not has_feature:
        raise ValueError(
            "subtasks require a subtask_index feature.")
    if isinstance(subtasks, (str, bytes)) \
            or not isinstance(subtasks, Sequence):
        raise ValueError("subtasks must be a sequence of strings.")
    result = tuple(subtasks)
    if not result or any(not isinstance(value, str) or not value
                         for value in result):
        raise ValueError("subtasks must contain non-empty strings.")
    if len(set(result)) != len(result):
        raise ValueError("subtasks must not contain duplicates.")
    return result


class PaimonLeRobotWriter:
    """Collect LeRobot frames and commit completed episodes to Paimon."""

    def __init__(
            self,
            connection,
            table_name: str,
            *,
            fps: int,
            features: Mapping[str, Mapping[str, object]],
            subtasks: Optional[Sequence[str]] = None,
            episodes_per_commit: int = -1,
            options: Optional[Mapping[str, object]] = None):
        if isinstance(fps, bool) or not isinstance(fps, int) or fps <= 0:
            raise ValueError("fps must be a positive integer.")
        if isinstance(episodes_per_commit, bool) \
                or not isinstance(episodes_per_commit, int) \
                or episodes_per_commit == 0 \
                or episodes_per_commit < -1:
            raise ValueError(
                "episodes_per_commit must be -1 or a positive integer.")
        if not isinstance(features, Mapping) or not features:
            raise ValueError("features must be a non-empty mapping.")
        if "task" in features:
            raise ValueError("task is managed by PaimonLeRobotWriter.")
        if "dataset_id" in features:
            raise ValueError("dataset_id is managed by PaimonLeRobotWriter.")
        video_fields = _video_feature_names({"features": features})
        if video_fields:
            raise ValueError(
                "PaimonLeRobotWriter does not support video features: %s."
                % ", ".join(video_fields))
        requested_subtasks = _validate_subtasks(
            subtasks, "subtask_index" in features)
        _lerobot_stats_functions()

        self.fps = fps
        self.episodes_per_commit = episodes_per_commit
        self.features = copy.deepcopy(dict(features))
        self._user_features = copy.deepcopy(dict(features))
        self.features.update(copy.deepcopy(_DEFAULT_FEATURES))
        _validate_v3_required_features({"features": self.features})
        self._source_schema = _schema_from_info({"features": self.features}).append(
            pa.field("dataset_id", pa.string(), nullable=False))
        metadata = self._writer_metadata(self.features)
        self._episodes_schema = metadata["episodes_schema"]
        create_options = dict(options or {})
        reserved_options = set(_COMPANION_OPTION_KEYS.values()).intersection(
            create_options)
        if reserved_options:
            raise ValueError(
                "%s are managed by PaimonLeRobotWriter."
                % sorted(reserved_options))
        create_options.update(_managed_table_options(
            connection._identifier(table_name)))
        self._table = get_table_if_exists(connection, table_name)
        created = self._table is None
        if created:
            if "subtask_index" in self.features \
                    and requested_subtasks is None:
                raise ValueError(
                    "subtasks are required when creating a table with "
                    "subtask_index.")
            self._table = connection.create_table(
                table_name,
                schema=self._source_schema,
                options=create_options,
            )
        self._target_schema = _target_schema(self._table.raw_table)
        _validate_lerobot_schema(
            self._source_schema, self._target_schema, table_name)
        strict_arrow_table(
            pa.Table.from_batches([], schema=self._source_schema),
            self._target_schema,
            table_name,
            0,
            "LeRobot",
        )
        self._metadata_tables = (
            _prepare_metadata_tables(
                connection, _plan_metadata_tables(metadata, self._table.raw_table.schema()))
            if created else self._open_metadata_tables(
                connection, self._table.raw_table, metadata)
        )

        (self.num_frames, self.num_episodes, self._task_indices,
         self._stats, stored_subtasks, self._dataset_uuid) = \
            self._load_existing_state()
        if stored_subtasks is not None:
            if requested_subtasks is not None \
                    and requested_subtasks != stored_subtasks:
                raise ValueError(
                    "subtasks do not match the existing LeRobot table.")
            self.subtasks = stored_subtasks
        else:
            self.subtasks = requested_subtasks
        if "subtask_index" in self.features and self.subtasks is None:
            raise ValueError(
                "subtasks are required when creating a table with "
                "subtask_index.")
        self._next_task_index = (
            max(self._task_indices.values()) + 1
            if self._task_indices else 0
        )
        self.pending_episodes = 0
        self._episode_frames = []
        self._pending_episode_rows = []
        self._table_write = None
        self._table_commit = None
        self._snapshot_recorder = None
        self._finalized = False
        self._failed = False

    @staticmethod
    def _writer_metadata(features):
        return {
            "episodes_schema": _episode_schema(features).append(
                pa.field("dataset_id", pa.string(), nullable=False)),
            "datasets_table": pa.Table.from_pylist([], schema=(
                _WRITER_DATASETS_SCHEMA if _stats_convention() == "0.7" else _LEGACY_DATASETS_SCHEMA)),
        }

    @staticmethod
    def _open_metadata_tables(connection, frames_table, metadata):
        identifiers = _companion_table_identifiers(frames_table)
        expected = {"episodes": metadata["episodes_schema"],
                    "datasets": metadata["datasets_table"].schema}
        if set(identifiers) != set(expected):
            raise ValueError(
                "PaimonLeRobotWriter companion tables do not match "
                "the declared features.")
        tables = {
            name: connection.catalog.get_table(identifier)
            for name, identifier in identifiers.items()
        }
        for name, table in tables.items():
            actual = _target_schema(table)
            supported = (expected[name],)
            if name == "datasets":
                supported = (_DATASETS_SCHEMA, _WRITER_DATASETS_SCHEMA)
                if _READ_CONTROL_STATS_COLUMN in actual.names:
                    field = actual.field(_READ_CONTROL_STATS_COLUMN)
                    if (field.metadata or {}).get(b"description") != _READ_CONTROL_STATS_DESCRIPTION.encode("utf-8"):
                        raise ValueError("LeRobot control statistics column is not managed by PyPaimon.")
                    supported = (_LEGACY_DATASETS_SCHEMA, _LEGACY_DATASETS_SCHEMA.append(_WRITER_FORMAT_FIELD))
            if not any(arrow_schemas_compatible(actual, schema) for schema in supported):
                raise ValueError(
                    "LeRobot %s companion schema does not match "
                    "PaimonLeRobotWriter." % name)
            if name == "datasets" and _WRITER_FORMAT_COLUMN in actual.names and (
                    actual.field(_WRITER_FORMAT_COLUMN).metadata or {}).get(b"description") != \
                    _WRITER_FORMAT_DESCRIPTION.encode("utf-8"):
                raise ValueError("LeRobot writer format column is not managed by PyPaimon.")
        return tables

    def _load_existing_state(self):
        snapshot = self._table.raw_table.latest_snapshot()
        if snapshot is None:
            if any(table.latest_snapshot() is not None
                   for table in self._metadata_tables.values()):
                raise ValueError(
                    "Existing LeRobot table group state is inconsistent.")
            return 0, 0, {}, None, None, _next_dataset_uuid()
        properties = snapshot.properties or {}
        if _STATE_VERSION in properties:
            state = self._state_from_snapshot_properties(properties)
            metadata_state = self._state_from_companion_tables()
            if state != metadata_state[:2]:
                raise ValueError(
                    "Existing LeRobot table group state is inconsistent.")
            return metadata_state
        if any(key.startswith(_STATE_PREFIX) for key in properties):
            raise ValueError("Existing LeRobot snapshot state is incomplete.")
        return self._state_from_companion_tables()

    def _state_from_companion_tables(self):
        datasets = self._metadata_tables["datasets"]
        snapshot = datasets.latest_snapshot()
        if snapshot is None:
            raise ValueError("Existing LeRobot Dataset metadata is invalid.")
        # Read the aggregate and its convention from the same committed snapshot.
        sources = _read_arrow(datasets.copy({"scan.snapshot-id": str(snapshot.id)})).to_pylist()
        if len(sources) != 1:
            raise ValueError("Existing LeRobot Dataset metadata is invalid.")
        source_row = sources[0]
        if source_row.get(_WRITER_FORMAT_COLUMN) not in (None, 2):
            raise ValueError("Unsupported LeRobot writer format version %r."
                             % source_row[_WRITER_FORMAT_COLUMN])
        try:
            source_id = source_row["id"]
            if str(uuid.UUID(source_id)) != source_id \
                    or uuid.UUID(source_id).version != 7:
                raise ValueError("Expected a UUIDv7 Dataset ID.")
        except (KeyError, TypeError, ValueError) as error:
            raise ValueError(
                "Existing LeRobot Dataset metadata is invalid.") from error
        task_rows = source_row["tasks"]
        task_rows.sort(key=lambda row: row["task_index"])
        task_indices = {}
        for expected, row in enumerate(task_rows):
            task = row["task"]
            if row["task_index"] != expected or not isinstance(task, str) \
                    or task in task_indices:
                raise ValueError(
                    "Existing LeRobot task metadata is invalid.")
            task_indices[task] = expected

        subtasks = None
        if source_row["subtasks"] is not None:
            subtask_rows = source_row["subtasks"]
            subtask_rows.sort(key=lambda row: row["subtask_index"])
            labels = []
            for expected, row in enumerate(subtask_rows):
                label = row["subtask"]
                if row["subtask_index"] != expected \
                        or not isinstance(label, str) or not label \
                        or label in labels:
                    raise ValueError(
                        "Existing LeRobot subtask metadata is invalid.")
                labels.append(label)
            if not labels:
                raise ValueError(
                    "Existing LeRobot subtask metadata is empty.")
            subtasks = tuple(labels)

        episode_rows = _read_arrow(
            self._metadata_tables["episodes"],
            _EPISODE_STATE_COLUMNS,
        ).to_pylist()
        episode_rows.sort(key=lambda row: row["episode_index"])
        next_index = 0
        for expected, row in enumerate(episode_rows):
            if row["episode_index"] != expected \
                    or row["dataset_id"] != source_id \
                    or row["dataset_from_index"] != next_index \
                    or row["dataset_to_index"] <= next_index \
                    or row["length"] != (
                        row["dataset_to_index"] - next_index) \
                    or row["stats/index/count"] != [row["length"]] \
                    or any(task not in task_indices
                           for task in row["tasks"]):
                raise ValueError(
                    "Existing LeRobot episode metadata is invalid.")
            next_index = row["dataset_to_index"]

        info = json.loads(source_row["info"])
        if int(info.get("fps", -1)) != self.fps \
                or info.get("features") != json.loads(json.dumps(
                    self.features, ensure_ascii=False)) \
                or info.get("total_frames") != next_index \
                or info.get("total_episodes") != len(episode_rows) \
                or info.get("total_tasks") != len(task_indices):
            raise ValueError(
                "Existing LeRobot info metadata is inconsistent.")
        stats = json.loads(source_row["stats"])
        expected_stats = {
            name for name, feature in self.features.items()
            if feature.get("dtype") != "string"
        }
        if set(stats) != expected_stats or any(
                set(feature_stats) != set(_STAT_NAMES)
                for feature_stats in stats.values()):
            raise ValueError(
                "Existing LeRobot stats metadata is inconsistent.")
        numpy_stats = {
            name: {
                stat: np.asarray(value)
                for stat, value in feature_stats.items()
            }
            for name, feature_stats in stats.items()
        }
        try:
            _aggregate_stats([numpy_stats], self.features)
        except (TypeError, ValueError) as error:
            raise ValueError(
                "Existing LeRobot stats metadata is invalid.") from error
        if any(numpy_stats[name]["count"].tolist() != [next_index]
               for name in expected_stats if self.features[name].get("dtype") != "image"):
            raise ValueError(
                "Existing LeRobot stats metadata is inconsistent.")
        if (snapshot.properties or {}).get(_STATS_CONVENTION) != _stats_convention():
            # Unknown or different image weights and quantiles require rebuilding.
            try:
                numpy_stats = self._restore_episode_stats()
                _aggregate_stats([numpy_stats], self.features)
            except (TypeError, ValueError) as error:
                raise ValueError("Existing LeRobot episode statistics are invalid.") from error
            if numpy_stats["index"]["count"].tolist() != [next_index]:
                raise ValueError("Existing LeRobot episode statistics are inconsistent.")
        return (next_index, len(episode_rows), task_indices, numpy_stats,
                subtasks, source_id)

    def _restore_episode_stats(self):
        features = {name: feature for name, feature in self.features.items()
                    if feature.get("dtype") != "string"}
        columns = ["length"] + [
            "stats/%s/%s" % (name, stat)
            for name in features for stat in _STAT_NAMES
        ]
        builder = self._metadata_tables["episodes"].new_read_builder().with_projection(columns)
        sample_indices = _lerobot_stats_functions()[4]
        use_episode_length = _stats_convention() == "0.7"
        stats = None
        with managed_arrow_reader(
                builder.new_read(), builder.new_scan().plan(), parallelism=1) as reader:
            for batch in reader:
                for offset in range(0, len(batch), 64):
                    for row in batch.slice(offset, 64).to_pylist():
                        episode_stats = {
                            name: {stat: np.asarray(row["stats/%s/%s" % (name, stat)])
                                   for stat in _STAT_NAMES}
                            for name in features
                        }
                        for name, feature in features.items():
                            if feature.get("dtype") == "image":
                                count = (row["length"] if use_episode_length
                                         else len(sample_indices(row["length"])))
                                episode_stats[name]["count"] = np.array([count], dtype=np.int64)
                            elif episode_stats[name]["count"].tolist() != [row["length"]]:
                                raise ValueError("Existing LeRobot episode %s count is inconsistent." % name)
                        stats = (_aggregate_stats([stats, episode_stats], self.features)
                                 if stats is not None else episode_stats)
        if stats is None:
            raise ValueError("Existing LeRobot episode statistics are empty.")
        return stats

    @staticmethod
    def _state_from_snapshot_properties(properties):
        if properties[_STATE_VERSION] not in (_STATE_VERSION_VALUE, "2"):
            raise ValueError(
                "Unsupported LeRobot snapshot state version %r."
                % properties[_STATE_VERSION])
        try:
            next_index = int(properties[_NEXT_INDEX])
            next_episode_index = int(properties[_NEXT_EPISODE_INDEX])
        except (KeyError, TypeError, ValueError) as error:
            raise ValueError(
                "Existing LeRobot snapshot state is invalid.") from error
        if next_index < 0 or next_episode_index < 0:
            raise ValueError("Existing LeRobot snapshot state is invalid.")
        return next_index, next_episode_index

    def _snapshot_properties(self):
        return {
            _STATE_VERSION: _STATE_VERSION_VALUE,
            _NEXT_INDEX: str(self.num_frames),
            _NEXT_EPISODE_INDEX: str(self.num_episodes),
        }

    def add_frame(self, frame):
        self._require_open("add_frame")
        if not isinstance(frame, Mapping):
            raise ValueError("frame must be a mapping.")
        expected = set(self._user_features)
        actual = set(frame) - {"task"}
        if actual != expected:
            missing = sorted(expected - actual)
            extra = sorted(actual - expected)
            raise ValueError(
                "LeRobot frame fields do not match features; missing=%s, "
                "extra=%s." % (missing, extra))
        task = frame.get("task")
        if not isinstance(task, str):
            raise ValueError("LeRobot frame task must be a string.")

        values = {"task": task}
        for name, feature in self._user_features.items():
            if feature.get("dtype") == "image":
                value = self._image_bytes(frame[name], feature, name)
            else:
                value = self._normalize_frame_value(
                    frame[name], feature, name)
            if name == "subtask_index" \
                    and (value < 0 or value >= len(self.subtasks)):
                raise ValueError(
                    "LeRobot frame subtask_index %d outside [0, %d)."
                    % (value, len(self.subtasks)))
            _safe_array(
                [value],
                self._source_schema.field(name),
                name,
                str(feature.get("dtype", "")),
            )
            values[name] = value
        self._episode_frames.append(values)

    @staticmethod
    def _normalize_frame_value(value, feature, name):
        numpy = getattr(value, "numpy", None)
        if callable(numpy):
            value = numpy()
        dtype = str(feature.get("dtype", ""))
        if dtype == "string":
            if not isinstance(value, str):
                raise ValueError(
                    "LeRobot feature %s must be a string." % name)
        else:
            if not isinstance(value, np.ndarray):
                raise ValueError(
                    "LeRobot feature %s must be a NumPy array." % name)
            if value.dtype != np.dtype(dtype):
                raise ValueError(
                    "LeRobot feature %s expected dtype %s, got %s."
                    % (name, dtype, value.dtype))
            expected_shape = _feature_shape(feature, name)
            if value.shape != expected_shape:
                raise ValueError(
                    "LeRobot feature %s expected shape %s, got %s."
                    % (name, expected_shape, value.shape))
        value = _normalize_value(value, feature, name)
        return value.tolist() if isinstance(value, np.ndarray) else value

    @staticmethod
    def _image_bytes(value, feature, name):
        actual_shape = _value_shape(value)
        getbands = getattr(value, "getbands", None)
        image_size = getattr(value, "size", None)
        if not actual_shape and callable(getbands) \
                and isinstance(image_size, tuple) and len(image_size) == 2:
            actual_shape = (image_size[1], image_size[0], len(getbands()))
        expected_shape = _feature_shape(feature, name)
        names = tuple(feature.get("names") or ())
        if names == ("height", "width", "channels"):
            channel_first_shape = (
                expected_shape[2], expected_shape[0], expected_shape[1])
            channel_last_shape = expected_shape
        else:
            channel_first_shape = expected_shape
            channel_last_shape = (
                (expected_shape[1], expected_shape[2], expected_shape[0])
                if len(expected_shape) == 3 else ()
            )
        if actual_shape and actual_shape != channel_first_shape \
                and actual_shape != channel_last_shape:
            raise ValueError(
                "LeRobot feature %s expected shape %s, got %s."
                % (name, expected_shape, actual_shape))
        return _encode_media_frame(
            value,
            channel_first=actual_shape == channel_first_shape,
        )

    def save_episode(self):
        self._require_open("save_episode")
        if not self._episode_frames:
            raise ValueError("Cannot save an empty LeRobot episode.")

        episode = self._episode_table()
        episode_stats = _compute_stats(episode, self.features)
        stats = (
            _aggregate_stats([self._stats, episode_stats], self.features)
            if self._stats is not None else episode_stats
        )
        try:
            self._ensure_batch()
            self._table_write.write_arrow(episode)
        except BaseException:
            self._fail_batch(abort=True)
            raise

        self.num_frames += episode.num_rows
        self.num_episodes += 1
        self.pending_episodes += 1
        self._pending_episode_rows.append({
            "dataset_id": self._dataset_uuid,
            "episode_index": self.num_episodes - 1,
            "dataset_from_index": self.num_frames - episode.num_rows,
            "dataset_to_index": self.num_frames,
            "tasks": list(dict.fromkeys(
                frame["task"] for frame in self._episode_frames)),
            "length": episode.num_rows,
            **{
                "stats/%s/%s" % (feature, stat): value.tolist()
                for feature, feature_stats in episode_stats.items()
                for stat, value in feature_stats.items()
            },
        })
        self._stats = stats
        self._episode_frames = []
        if self.episodes_per_commit != -1 \
                and self.pending_episodes >= self.episodes_per_commit:
            self.flush()
        return None

    def clear_episode_buffer(self, delete_images=True):
        self._require_open("clear_episode_buffer")
        self._episode_frames = []

    def has_pending_frames(self):
        return bool(self._episode_frames)

    def flush(self):
        self._require_open("flush")
        if self.pending_episodes == 0:
            return None

        commit_started = False
        resources = ExitStack()
        episode_write = None
        episode_messages = None
        episode_commit_started = False
        try:
            messages = self._table_write.prepare_commit()
            episode_builder = self._metadata_tables["episodes"].new_batch_write_builder()
            episode_commit = episode_builder.new_commit()
            resources.callback(episode_commit.close)
            episode_recorder = SnapshotIdRecorder()
            episode_commit.add_commit_callback(episode_recorder)
            episode_write = episode_builder.new_write()
            resources.callback(episode_write.close)
            episode_write.write_arrow(pa.Table.from_pylist(
                self._pending_episode_rows, schema=self._episodes_schema))
            episode_messages = episode_write.prepare_commit()
            info = {
                "codebase_version": "v3.0",
                "fps": self.fps,
                "features": self.features,
                "total_frames": self.num_frames,
                "total_episodes": self.num_episodes,
                "total_tasks": len(self._task_indices),
                "splits": {
                    "train": "0:%d" % self.num_episodes,
                },
            }
            task_rows = [
                {"task_index": index, "task": task}
                for task, index in sorted(
                    self._task_indices.items(), key=lambda item: item[1])]
            subtask_rows = (None if self.subtasks is None else [
                {"subtask_index": index, "subtask": text}
                for index, text in enumerate(self.subtasks)])
            dataset_row = {
                "id": self._dataset_uuid,
                "name": None,
                "info": json.dumps(_json_value(info), ensure_ascii=False),
                "tasks": task_rows,
                "subtasks": subtask_rows,
                "stats": json.dumps(_json_value(self._stats), ensure_ascii=False),
            }
            datasets = self._metadata_tables["datasets"]
            if _stats_convention() == "0.7" and _WRITER_FORMAT_COLUMN not in _target_schema(datasets).names:
                from pypaimon.schema.data_types import AtomicType
                from pypaimon.schema.schema_change import SchemaChange

                # Prepare both components before upgrading; a rejected ALTER must
                # leave the published group unchanged and resumable.
                self._table.catalog.alter_table(datasets.identifier, [SchemaChange.add_column(
                    _WRITER_FORMAT_COLUMN, AtomicType("INT"), comment=_WRITER_FORMAT_DESCRIPTION)])
                datasets = self._table.catalog.get_table(datasets.identifier)
                self._metadata_tables["datasets"] = datasets
            dataset_schema = _target_schema(datasets)
            if _WRITER_FORMAT_COLUMN in dataset_schema.names:
                dataset_row[_WRITER_FORMAT_COLUMN] = 2
            episode_commit_started = True
            episode_commit.commit(episode_messages)
            if episode_recorder.snapshot_id is None:
                raise RuntimeError("LeRobot metadata commit has no snapshot id.")
            resources.close()
            _overwrite_arrow(
                datasets,
                pa.Table.from_pylist([dataset_row], schema=dataset_schema),
                snapshot_properties={_STATS_CONVENTION: _stats_convention()})
            commit_started = True
            self._table_commit.commit(
                messages,
                snapshot_properties=self._snapshot_properties())
            snapshot_id = self._snapshot_recorder.snapshot_id
            if snapshot_id is None:
                raise RuntimeError(
                    "LeRobot batch committed without reporting a snapshot id.")
            self._close_batch()
            if self._table.raw_table.create_global_index("index", index_type="btree") <= 0:
                raise RuntimeError(
                    "LeRobot frames committed without a readable index.")
        except BaseException:
            self._fail_batch(abort=not commit_started)
            raise
        finally:
            try:
                if episode_write is not None and not episode_commit_started:
                    if episode_messages is None:
                        episode_write.abort()
                    else:
                        episode_commit.abort(episode_messages)
            finally:
                resources.close()
        self.pending_episodes = 0
        self._pending_episode_rows = []
        return None

    def finalize(self):
        if self._finalized:
            return None
        self._require_open("finalize")
        if self._episode_frames:
            raise RuntimeError(
                "Cannot finalize with unsaved LeRobot frames; call "
                "save_episode() or clear_episode_buffer() first.")
        self.flush()
        self._finalized = True
        return None

    def _episode_table(self):
        """Build one episode as a target-schema ``pyarrow.Table``."""
        episode_index = self.num_episodes
        first_index = self.num_frames
        size = len(self._episode_frames)
        tasks = [frame["task"] for frame in self._episode_frames]
        task_indices = []
        for task in tasks:
            if task not in self._task_indices:
                self._task_indices[task] = self._next_task_index
                self._next_task_index += 1
            task_indices.append(self._task_indices[task])

        generated = {
            "timestamp": [index / self.fps for index in range(size)],
            "frame_index": list(range(size)),
            "episode_index": [episode_index] * size,
            "index": list(range(first_index, first_index + size)),
            "task_index": task_indices,
        }
        arrays = []
        for name, feature in self.features.items():
            values = generated.get(name)
            if values is None:
                values = [frame[name] for frame in self._episode_frames]
            field = self._source_schema.field(name)
            arrays.append(_safe_array(
                values, field, name, str(feature.get("dtype", ""))))
        arrays.append(pa.array([self._dataset_uuid] * size, type=pa.string()))
        source = pa.Table.from_arrays(arrays, schema=self._source_schema)
        return strict_arrow_table(
            source,
            self._target_schema,
            self._table.identifier,
            self.num_episodes,
            "LeRobot",
        )

    def _ensure_batch(self):
        if self._table_write is not None:
            return

        builder = self._table.raw_table.new_batch_write_builder()
        self._table_write = builder.new_write()
        self._table_commit = builder.new_commit()
        self._snapshot_recorder = SnapshotIdRecorder()
        self._table_commit.add_commit_callback(self._snapshot_recorder)

    def _fail_batch(self, abort):
        self._failed = True
        if abort and self._table_write is not None:
            self._table_write.abort()
        self._close_batch()

    def _close_batch(self):
        try:
            if self._table_write is not None:
                self._table_write.close()
        finally:
            if self._table_commit is not None:
                self._table_commit.close()
        self._table_write = None
        self._table_commit = None
        self._snapshot_recorder = None

    def _require_open(self, method):
        if self._failed:
            raise RuntimeError(
                "Cannot call %s() after a Paimon write failure." % method)
        if self._finalized:
            raise RuntimeError(
                "Cannot call %s() after finalize()." % method)
