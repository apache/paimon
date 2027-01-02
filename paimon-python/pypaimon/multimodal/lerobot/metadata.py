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

"""LeRobot component tables and training tags."""

from array import array
import json
import numbers
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from pypaimon import Schema as PaimonSchema
from pypaimon.schema.arrow_schema import arrow_schemas_compatible
from pypaimon.catalog.catalog_exception import (
    TableAlreadyExistException,
    TagNotExistException,
)
from pypaimon.catalog.catalog_utils import get_table_if_exists
from pypaimon.catalog.catalog_exception import is_native_catalog_error
from pypaimon.common.identifier import Identifier
from pypaimon.write.commit_callback import SnapshotIdRecorder
from pypaimon.multimodal.lerobot.loader import _nonnegative_integer, _validate_video_timestamp_range
from pypaimon.multimodal.table import _target_schema


_EPISODE_FPS_COLUMN = "fps"
_TABLE_SUFFIXES = {
    "datasets": "_datasets",
    "episodes": "_episodes",
}
_COMPANION_OPTION_KEYS = {
    name: "pypaimon.lerobot.%s-table" % name
    for name in _TABLE_SUFFIXES
}

_EMPTY_TASKS_SCHEMA = pa.schema([
    pa.field("task_index", pa.int64(), nullable=False),
    pa.field("task", pa.string(), nullable=False),
])
_EMPTY_EPISODES_SCHEMA = pa.schema([
    pa.field("episode_index", pa.int64(), nullable=False),
    pa.field("dataset_from_index", pa.int64(), nullable=False),
    pa.field("dataset_to_index", pa.int64(), nullable=False),
    pa.field("tasks", pa.list_(pa.string()), nullable=False),
    pa.field("length", pa.int64(), nullable=False),
])
_EPISODE_CONTROL_COLUMNS = [
    "episode_index",
    "dataset_from_index",
    "dataset_to_index",
    "tasks",
    "length",
]
_EPISODE_DATA_COLUMNS = ["data/chunk_index", "data/file_index"]


def _episode_data_file(index, values):
    return tuple(_nonnegative_integer(value, "Episode %d %s" % (index, name))
                 for name, value in zip(_EPISODE_DATA_COLUMNS, values))


class _EpisodeIndex:

    def __init__(self, video_fields=(), *, data_files=False):
        self.starts = array("q")
        self._ends = array("q")
        self._data_files = (array("q"), array("q")) if data_files else None
        self._task_offsets = array("q", [0])
        self._task_indices = array("q")
        self._video_fields = tuple(video_fields)
        self._video_indices = {
            field: (array("q"), array("q"))
            for field in self._video_fields
        }
        self._video_timestamps = {
            field: (array("d"), array("d"))
            for field in self._video_fields
        }

    def append(self, begin, end, task_indices, video_values=None, *, data_file=None):
        if self._data_files is not None:
            chunk, file_index = _episode_data_file(len(self.starts), data_file)
            chunks, files = self._data_files
            chunks.append(chunk)
            files.append(file_index)
        self.starts.append(begin)
        self._ends.append(end)
        self._task_indices.extend(task_indices)
        self._task_offsets.append(len(self._task_indices))
        video_values = video_values or {}
        for field in self._video_fields:
            values = video_values[field]
            chunk_indices, file_indices = self._video_indices[field]
            from_timestamps, to_timestamps = self._video_timestamps[field]
            chunk_indices.append(values[0])
            file_indices.append(values[1])
            from_timestamps.append(values[2])
            to_timestamps.append(values[3])

    def __len__(self):
        return len(self.starts)

    def __getitem__(self, index):
        if index < 0:
            index += len(self)
        if index < 0 or index >= len(self):
            raise IndexError(index)
        task_begin = self._task_offsets[index]
        task_end = self._task_offsets[index + 1]
        begin = self.starts[index]
        end = self._ends[index]
        result = {
            "episode_index": index,
            "dataset_from_index": begin,
            "dataset_to_index": end,
            "length": end - begin,
            "task_indices": self._task_indices[task_begin:task_end],
        }
        if self._data_files is not None:
            chunks, files = self._data_files
            result["data/chunk_index"] = chunks[index]
            result["data/file_index"] = files[index]
        for field in self._video_fields:
            chunk_indices, file_indices = self._video_indices[field]
            from_timestamps, to_timestamps = self._video_timestamps[field]
            prefix = "videos/%s/" % field
            result[prefix + "chunk_index"] = chunk_indices[index]
            result[prefix + "file_index"] = file_indices[index]
            result[prefix + "from_timestamp"] = from_timestamps[index]
            result[prefix + "to_timestamp"] = to_timestamps[index]
        return result


def _load_dataset_metadata(dataset, info, source):
    fps = _dataset_fps(info.get("fps"))
    stats = _source_stats(dataset, source)
    if stats is not None and not isinstance(stats, dict):
        raise ValueError("LeRobot statistics metadata must be an object.")
    total_tasks = int(info["total_tasks"])
    source_tasks = _source_tasks(dataset, source, total_tasks)
    tasks_table = (_source_vocabulary_index(source_tasks, "task")
                   if total_tasks else source_tasks)
    try:
        task_indices = _task_indices(tasks_table, total_tasks)
    except ValueError:
        task_indices = None
    source_subtasks = _source_subtasks(dataset, source)
    subtasks_table = (None if source_subtasks is None else
                      _source_vocabulary_index(source_subtasks, "subtask"))
    subtask_indices = _subtask_indices(subtasks_table, info)
    total_episodes = int(info["total_episodes"])
    episode_source = (
        _source_episodes(dataset, source)
        if total_episodes > 0
        else {"paths": [], "schema": _EMPTY_EPISODES_SCHEMA}
    )
    return {
        "fps": fps,
        "stats": stats,
        "episodes": None,
        "episodes_schema": episode_source["schema"],
        "episode_paths": episode_source["paths"],
        "source_tasks_table": source_tasks,
        "source_subtasks_table": source_subtasks,
        "tasks_table": tasks_table,
        "subtasks_table": subtasks_table,
        "source": source,
        "task_indices": task_indices,
        "total_frames": int(info["total_frames"]),
        "total_episodes": total_episodes,
        "subtask_indices": subtask_indices,
    }


def _companion_identifier(frames_identifier, suffix):
    identifier = (
        frames_identifier
        if isinstance(frames_identifier, Identifier)
        else Identifier.from_string(str(frames_identifier))
    )
    if identifier.is_system_table():
        raise ValueError(
            "LeRobot target cannot be a Paimon system table: %s"
            % frames_identifier)
    companion = Identifier(
        identifier.get_database_name(),
        identifier.get_table_name() + suffix,
        branch=identifier.get_branch_name(),
    )
    return "%s.%s" % (
        _quote_identifier_part(companion.get_database_name()),
        _quote_identifier_part(companion.get_object_name()),
    )


def _quote_identifier_part(value):
    return "`%s`" % value if "." in value else value


def _managed_table_options(frames_identifier):
    identifier = Identifier.from_string(str(frames_identifier))
    if identifier.get_branch_name() is not None:
        raise ValueError(
            "LeRobot import does not support table branches.")
    result = {}
    for name, suffix in _TABLE_SUFFIXES.items():
        result[_COMPANION_OPTION_KEYS[name]] = _companion_identifier(
            frames_identifier, suffix)
    return result


def _companion_table_identifiers(frames_table):
    options = frames_table.options()
    identifiers = {}
    for name, key in _COMPANION_OPTION_KEYS.items():
        value = options.get(key)
        if not value:
            raise ValueError(
                "LeRobot table %s is missing managed option %s."
                % (frames_table.identifier, key))
        identifiers[name] = value
    return identifiers


def _plan_metadata_tables(metadata, frames_schema):
    options = {
        "bucket": "-1",
        "row-tracking.enabled": "true",
        "data-evolution.enabled": "true",
    }
    return {
        name: (frames_schema.options[_COMPANION_OPTION_KEYS[name]],
               PaimonSchema.from_pyarrow_schema(schema, options=dict(options)))
        for name, schema in (
            ("episodes", metadata["episodes_schema"]),
            ("datasets", metadata["datasets_table"].schema),
        )
    }


def _prepare_metadata_tables(connection, schemas):
    tables = {}
    for name, (identifier, schema) in schemas.items():
        try:
            connection.catalog.create_table(
                identifier, schema, False)
        except TableAlreadyExistException as error:
            raise ValueError(
                "LeRobot metadata table %s already exists." % identifier
            ) from error
        table = connection.catalog.get_table(identifier)
        tables[name] = table
    return tables


def _initial_import_table(table):
    # The initial tags and BTree commits require exactly one APPEND per component.
    # Keep automatic compaction out of this commit without changing table defaults.
    return table.copy({"write-only": "true"})


def _commit_metadata(
        connection,
        tables,
        tag_name,
        metadata,
        frames_identifier,
        frames_snapshot_id,
        episodes_snapshot_id):
    _require_initial_snapshot("frames", frames_snapshot_id)
    _require_initial_snapshot("episodes", episodes_snapshot_id)
    component_snapshots = [
        (tables["episodes"].identifier, episodes_snapshot_id),
    ]
    snapshot_id = _append_arrow(_initial_import_table(tables["datasets"]), metadata["datasets_table"])
    _require_initial_snapshot("datasets", snapshot_id)
    component_snapshots.append((tables["datasets"].identifier, snapshot_id))
    frames_table = connection.catalog.get_table(frames_identifier)
    if "dataset_id" in _target_schema(frames_table).names:
        frames_snapshot_id = _build_initial_btree(
            frames_table, "dataset_id", frames_snapshot_id)
    frames_snapshot_id = _build_initial_btree(
        frames_table, "index", frames_snapshot_id)
    # Tag the root last so a failed component tag does not expose a root tag.
    component_snapshots.append((frames_identifier, frames_snapshot_id))
    if tag_name is not None:
        for identifier, snapshot_id in component_snapshots:
            _create_tag(connection.catalog, identifier, tag_name, snapshot_id)


def _build_initial_btree(table, column, data_snapshot_id):
    latest = table.latest_snapshot()
    if latest is None or latest.id != data_snapshot_id:
        raise RuntimeError(
            "LeRobot initial import detected concurrent writes to %s before "
            "building its %s BTree." % (table.identifier, column))
    added = table.create_global_index(column, index_type="btree")
    latest = table.latest_snapshot()
    if added <= 0 or latest is None or latest.id != data_snapshot_id + 1:
        raise RuntimeError(
            "LeRobot initial import could not publish an isolated "
            "%s BTree for %s." % (column, table.identifier))
    return latest.id


def create_lerobot_tag(connection, table_name, tag_name):
    """Tag a LeRobot group by its prefix or frame table name for training.

    Pause group writes until this call returns. Tags across tables are not an
    atomic transaction: use the name only after success, and read every
    component with that tag (never fall back to latest). Failed calls may leave
    partial tags. Retrying is safe while the component snapshots are unchanged.
    Returns a mapping from component name to tagged snapshot ID.
    """
    _validate_tag_name(tag_name)
    frames_identifier = connection._identifier(table_name)
    frames = get_table_if_exists(connection.catalog, frames_identifier)
    if frames is None:
        frames = connection.catalog.get_table(
            _companion_identifier(frames_identifier, "_frames"))
    identifiers = _companion_table_identifiers(frames)
    identifiers["frames"] = frames.identifier
    snapshots = {}
    for name, identifier in identifiers.items():
        table = connection.catalog.get_table(identifier)
        snapshot = table.latest_snapshot()
        if snapshot is None:
            raise ValueError("LeRobot component %s has no snapshot." % name)
        snapshots[name] = snapshot.id
        existing = _tag_snapshot_id(connection.catalog, identifier, tag_name)
        if existing is not None and existing != snapshot.id:
            raise ValueError(
                "LeRobot tag %s on %s already points to snapshot %s; "
                "use a new tag name." % (tag_name, identifier, existing))
    for name, identifier in identifiers.items():
        _create_tag(connection.catalog, identifier, tag_name, snapshots[name])
    return snapshots


_INTERNAL_TAG_PREFIX = "__paimon_lerobot_"


def _validate_tag_name(tag_name):
    if not isinstance(tag_name, str) or not tag_name.strip() \
            or any(character in tag_name for character in ("/", "\\", "\x00")):
        raise ValueError("tag_name must be a non-blank name without path separators.")
    if tag_name.startswith(_INTERNAL_TAG_PREFIX):
        raise ValueError("tag_name uses the reserved LeRobot internal prefix.")


def _require_initial_snapshot(component, snapshot_id):
    if snapshot_id is None:
        raise ValueError(
            "LeRobot import requires a non-empty %s component."
            % component)
    if snapshot_id != 1:
        raise RuntimeError(
            "LeRobot initial import detected concurrent writes to %s; "
            "expected snapshot 1, found %d." % (component, snapshot_id))


def _append_arrow(table, data, allow_empty=False, snapshot_properties=None):
    return _append_arrow_tables(table, [data], allow_empty=allow_empty, snapshot_properties=snapshot_properties)


def _overwrite_arrow(table, data, snapshot_properties=None):
    target_schema = _target_schema(table)
    if not arrow_schemas_compatible(data.schema, target_schema):
        raise ValueError(
            "LeRobot component schema %s does not match target %s."
            % (data.schema, target_schema))
    builder = table.new_batch_write_builder().overwrite()
    table_write = builder.new_write()
    table_commit = builder.new_commit()
    commit_started = False
    try:
        table_write.write_arrow(data)
        messages = table_write.prepare_commit()
        commit_started = True
        if snapshot_properties is None:
            table_commit.commit(messages)
        else:
            table_commit.commit(messages, snapshot_properties=snapshot_properties)
    except BaseException:
        if not commit_started:
            table_write.abort()
        raise
    finally:
        try:
            table_write.close()
        finally:
            table_commit.close()


def _append_arrow_tables(table, tables, allow_empty=False, snapshot_properties=None):
    if allow_empty:
        table = table.copy({"snapshot.ignore-empty-commit": "false"})
    builder = table.new_batch_write_builder()
    table_write = None
    table_commit = None
    commit_started = False
    recorder = SnapshotIdRecorder()
    try:
        table_write = builder.new_write()
        table_commit = builder.new_commit()
        table_commit.add_commit_callback(recorder)
        row_count = 0
        target_schema = _target_schema(table)
        for data in tables:
            if data.num_rows == 0:
                continue
            if not arrow_schemas_compatible(data.schema, target_schema):
                raise ValueError(
                    "LeRobot component schema %s does not match target %s."
                    % (data.schema, target_schema))
            table_write.write_arrow(data)
            row_count += data.num_rows
            del data
        if row_count == 0 and not allow_empty:
            table_write.abort()
            return None
        messages = table_write.prepare_commit()
        commit_started = True
        if snapshot_properties is None:
            table_commit.commit(messages)
        else:
            table_commit.commit(messages, snapshot_properties=snapshot_properties)
        if recorder.snapshot_id is None:
            raise RuntimeError("LeRobot metadata commit has no snapshot id.")
        return recorder.snapshot_id
    except BaseException:
        if table_write is not None and not commit_started:
            table_write.abort()
        raise
    finally:
        try:
            if table_write is not None:
                table_write.close()
        finally:
            if table_commit is not None:
                table_commit.close()


def _create_tag(catalog, identifier, tag_name, snapshot_id):
    try:
        try:
            catalog.create_tag(
                identifier, tag_name, snapshot_id=snapshot_id)
        except NotImplementedError:
            catalog.get_table(identifier).create_tag(
                tag_name, snapshot_id=snapshot_id)
    except Exception as error:
        try:
            actual_snapshot_id = _tag_snapshot_id(
                catalog, identifier, tag_name)
        except Exception:
            raise error
        if actual_snapshot_id == snapshot_id:
            return
        if actual_snapshot_id is not None:
            raise RuntimeError(
                "LeRobot tag %s on %s points to snapshot %s; expected %s."
                % (tag_name, identifier, actual_snapshot_id, snapshot_id)
            ) from error
        raise error


def _delete_tag(catalog, identifier, tag_name):
    try:
        try:
            catalog.delete_tag(identifier, tag_name)
        except NotImplementedError:
            catalog.get_table(identifier).delete_tag(tag_name)
    except TagNotExistException:
        pass
    except ValueError as error:
        if not is_native_catalog_error(error, 404, "TAG"):
            raise


def _tag_snapshot_id(catalog, identifier, tag_name):
    snapshot = _tag_snapshot(catalog, identifier, tag_name)
    return None if snapshot is None else snapshot.id


def _tag_snapshot(catalog, identifier, tag_name):
    try:
        response = catalog.get_tag(identifier, tag_name)
        snapshot = response.snapshot
    except TagNotExistException:
        return None
    except ValueError as error:
        if is_native_catalog_error(error, 404, 'TAG'):
            return None
        raise
    except NotImplementedError:
        snapshot = catalog.get_table(identifier).get_tag(tag_name)
    return snapshot


def _source_stats(dataset, source):
    if source.file_io is not None:
        from pypaimon.multimodal.lerobot.source import (
            _read_remote_json,
            _remote_path,
        )
        path = _remote_path(source.path, "meta/stats.json")
        try:
            source.file_io.get_file_status(path)
        except FileNotFoundError:
            return None
        return _read_remote_json(source.file_io, path)
    root = _metadata_root(dataset, source)
    path = root / "meta" / "stats.json"
    if not path.is_file():
        return None
    with path.open("r", encoding="utf-8") as file:
        return json.load(file)


def _source_tasks(dataset, source, total_tasks):
    if total_tasks == 0:
        return pa.Table.from_pylist([], schema=_EMPTY_TASKS_SCHEMA)
    if source.file_io is not None:
        from pypaimon.multimodal.lerobot.source import (
            _read_remote_parquet,
            _remote_path,
        )
        path = _remote_path(source.path, "meta/tasks.parquet")
        return _read_remote_parquet(source.file_io, path)
    path = _metadata_root(dataset, source) / "meta" / "tasks.parquet"
    try:
        return pq.read_table(path)
    except (OSError, ValueError, pa.ArrowException) as error:
        raise ValueError(
            "Cannot read LeRobot task metadata %s: %s" % (path, error)
        ) from error


def _source_subtasks(dataset, source):
    if source.file_io is not None:
        from pypaimon.multimodal.lerobot.source import (
            _read_remote_parquet,
            _remote_path,
        )
        path = _remote_path(source.path, "meta/subtasks.parquet")
        try:
            source.file_io.get_file_status(path)
        except FileNotFoundError:
            return None
        return _read_remote_parquet(source.file_io, path)
    path = _metadata_root(dataset, source) / "meta" / "subtasks.parquet"
    if not path.is_file():
        return None
    try:
        return pq.read_table(path)
    except (OSError, ValueError, pa.ArrowException) as error:
        raise ValueError(
            "Cannot read LeRobot subtask metadata %s: %s" % (path, error)
        ) from error


def _source_vocabulary_index(table, component):
    """Accept a named text column when source Parquet omits Pandas metadata."""
    if b"pandas" in (table.schema.metadata or {}):
        return table
    index_column = component + "_index"
    if set(table.column_names) != {index_column, component} \
            or not (pa.types.is_string(table.schema.field(component).type)
                    or pa.types.is_large_string(table.schema.field(component).type)):
        return table
    import pandas as pd
    frame = table.to_pandas().set_index(component)
    frame.index = pd.Index(frame.index, name=component)
    return pa.Table.from_pandas(frame, preserve_index=True)


def _source_episodes(dataset, source):
    if source.file_io is not None:
        from pypaimon.multimodal.lerobot.source import (
            _read_remote_parquet_schema,
            _remote_parquet_files,
            _remote_path,
        )
        directory = _remote_path(source.path, "meta/episodes")
        paths = _remote_parquet_files(source.file_io, directory)

        def read_schema(path):
            return _read_remote_parquet_schema(source.file_io, path)

    else:
        directory = _metadata_root(dataset, source) / "meta" / "episodes"
        paths = sorted(directory.rglob("*.parquet"))
        read_schema = pq.read_schema

    if not paths:
        return {
            "paths": [],
            "schema": _EMPTY_EPISODES_SCHEMA,
        }
    try:
        schemas = [_normalize_episode_tasks_schema(read_schema(path))
                   for path in paths]
        schema = schemas[0]
        if any(not item.equals(schema, check_metadata=False)
               for item in schemas[1:]):
            raise ValueError("Episode Parquet schemas are inconsistent.")
    except (OSError, ValueError, pa.ArrowException) as error:
        raise ValueError(
            "Cannot read LeRobot Episode metadata %s: %s"
            % (directory, error)) from error
    return {"paths": paths, "schema": schema}


def _normalize_episode_tasks_schema(schema):
    index = schema.get_field_index("tasks")
    if index >= 0:
        field = schema.field(index)
        if pa.types.is_list(field.type) and pa.types.is_null(field.type.value_type):
            return schema.set(index, field.with_type(pa.list_(pa.string())))
    return schema


class _MissingEpisodeTasks(ValueError):
    pass


def _episode_task_indices(names, task_indices, episode_index):
    names = names or []
    if isinstance(names, str):
        names = [names]
    if task_indices and not names:
        raise _MissingEpisodeTasks(
            "LeRobot Episode %d does not declare any task." % episode_index)
    try:
        result = [task_indices[str(name)] for name in names]
    except (KeyError, TypeError) as error:
        raise ValueError(
            "LeRobot Episode %d refers to an unknown task." % episode_index
        ) from error
    # This list is only for validation; preserve the original Episode row.
    return list(dict.fromkeys(result))


def _episode_task_names(metadata, episode_index, names):
    return names or metadata.get("filled_episode_tasks", {}).get(episode_index, names)


def _repair_task_metadata(dataset, info, metadata):
    """Resolve missing Episode labels and a shared vocabulary from source frame IDs."""
    from pypaimon.multimodal.lerobot.source import (
        _RemoteLeRobotDataset, _pandas_index_column, _read_remote_parquet, _remote_source_path,
    )

    dictionary = metadata["tasks_table"]
    label_column = _pandas_index_column(dictionary.schema, "task")
    source_labels = {}
    source_ids = {}
    for row in dictionary.select(["task_index", label_column]).to_pylist():
        task_id = _integer(row["task_index"], "task_index")
        label = row[label_column]
        if task_id < 0 or not isinstance(label, str) or not label.strip():
            raise ValueError("LeRobot task metadata is invalid: %s" % row)
        source_labels.setdefault(task_id, set()).add(label)
        source_ids.setdefault(label, set()).add(task_id)

    groups = {}
    expected_begin = 0
    expected_index = 0
    columns = ["episode_index", "dataset_from_index", "dataset_to_index",
               "data/chunk_index", "data/file_index", "length", "tasks"]
    for table in _source_episode_tables(metadata):
        for episode in table.select(columns).to_pylist():
            index = _integer(episode["episode_index"], "episode_index")
            begin = _integer(episode["dataset_from_index"], "dataset_from_index")
            end = _integer(episode["dataset_to_index"], "dataset_to_index")
            length = _integer(episode["length"], "length")
            if index != expected_index or begin != expected_begin or length <= 0 or end - begin != length:
                raise ValueError("LeRobot Episode %d has inconsistent index, range, or length." % index)
            _episode_data_file(index, (episode[name] for name in _EPISODE_DATA_COLUMNS))
            path = _RemoteLeRobotDataset._data_path(episode, info)
            groups.setdefault(path, []).append(episode)
            expected_begin, expected_index = end, index + 1
    if expected_begin != metadata["total_frames"] or expected_index != metadata["total_episodes"]:
        raise ValueError("LeRobot Episode metadata does not cover the declared Dataset.")

    observed = {}
    filled = {}
    declared_labels = set()
    tasks_type = metadata["episodes_schema"].field("tasks").type
    scalar_tasks = pa.types.is_string(tasks_type) or pa.types.is_large_string(tasks_type)
    source = metadata["source"]
    for relative, group in groups.items():
        if source.file_io is not None:
            path = _remote_source_path(source.path, relative, "info.data_path", source.file_io)
            column = _read_remote_parquet(source.file_io, path, columns=["task_index"])["task_index"]
        else:
            path = _metadata_root(dataset, source) / relative
            column = pq.read_table(path, columns=["task_index"])["task_index"]
        start = next_frame = group[0]["dataset_from_index"]
        for episode in group:
            index = episode["episode_index"]
            begin, end = episode["dataset_from_index"], episode["dataset_to_index"]
            if begin != next_frame or end - start > len(column):
                raise ValueError("LeRobot data file %s does not cover Episode %d." % (path, index))
            task_ids = [_integer(value, "task_index")
                        for value in column.slice(begin - start, end - begin).unique().to_pylist()]
            if not set(task_ids).issubset(source_labels):
                raise ValueError("LeRobot Episode %d uses task IDs missing from the dictionary." % index)
            for task_id in task_ids:
                if len(source_labels[task_id]) != 1:
                    raise ValueError("LeRobot Episode %d uses task ID %d with conflicting labels."
                                     % (index, task_id))
                observed[task_id] = next(iter(source_labels[task_id]))
            actual_labels = {observed[task_id] for task_id in task_ids}
            names = episode["tasks"]
            if names:
                names = {names} if isinstance(names, str) else set(names)
                if not names.issubset(source_ids) or not actual_labels.issubset(names):
                    raise ValueError(
                        "LeRobot Episode %d tasks %r disagree with frame task labels %r."
                        % (index, sorted(names), sorted(actual_labels)))
                declared_labels.update(names)
            elif scalar_tasks:
                if len(actual_labels) != 1:
                    raise ValueError("LeRobot Episode %d needs exactly one task for a string tasks column."
                                     % index)
                filled[index] = next(iter(actual_labels))
            else:
                filled[index] = sorted(actual_labels)
            next_frame = end
        if next_frame - start != len(column):
            raise ValueError("LeRobot data file %s has an unexpected frame count." % path)

    if metadata["task_indices"] is None:
        names_to_ids = {name: task_id for task_id, name in observed.items()}
        if len(names_to_ids) != len(observed):
            raise ValueError("LeRobot task metadata repeats a name for used task IDs.")
        scoped = dict(observed)
        for label in sorted(declared_labels.difference(names_to_ids)):
            candidates = source_ids[label]
            if len(candidates) != 1:
                raise ValueError("LeRobot Episode task %r has ambiguous task IDs." % label)
            task_id = next(iter(candidates))
            if len(source_labels[task_id]) != 1:
                raise ValueError("LeRobot Episode task %r uses task ID %d with conflicting labels."
                                 % (label, task_id))
            scoped[task_id] = label
            names_to_ids[label] = task_id
        if len(scoped) != int(info["total_tasks"]):
            raise ValueError("LeRobot used task count %d does not match total_tasks=%d."
                             % (len(scoped), int(info["total_tasks"])))
        scoped_table = pa.Table.from_pylist([
            {"task_index": task_id, "task": scoped[task_id]} for task_id in sorted(scoped)
        ], schema=_EMPTY_TASKS_SCHEMA)
        metadata["source_tasks_table"] = metadata["tasks_table"] = scoped_table
        metadata["task_indices"] = names_to_ids

    metadata["filled_episode_tasks"] = filled


def _validated_episode_tables(metadata, video_rates=None, check_episode_fps=False):
    video_rates = video_rates or {}
    data_files = metadata["source"].file_io is not None
    episodes = _EpisodeIndex(video_rates, data_files=data_files)
    expected_begin = 0
    video_columns = [
        "videos/%s/%s" % (field, suffix)
        for field in video_rates
        for suffix in (
            "chunk_index", "file_index", "from_timestamp", "to_timestamp")
    ]
    required_columns = _EPISODE_CONTROL_COLUMNS + video_columns
    if data_files:
        required_columns += _EPISODE_DATA_COLUMNS
    for table in _source_episode_tables(metadata):
        missing = [
            name for name in required_columns
            if name not in table.column_names
        ]
        if missing:
            raise ValueError(
                "LeRobot Episode metadata is missing columns: %s."
                % ", ".join(missing))
        if check_episode_fps and _EPISODE_FPS_COLUMN in table.column_names:
            for ordinal, value in enumerate(table[_EPISODE_FPS_COLUMN].to_pylist()):
                rate = _positive_integer(value, "episode fps")
                if rate != metadata["fps"]:
                    raise ValueError(
                        "LeRobot episode %d fps does not match info.fps."
                        % (len(episodes) + ordinal))
        controls = table.select(required_columns)
        columns = {
            name: controls.column(name)
            for name in required_columns
        }
        for offset in range(controls.num_rows):
            index = _integer(
                columns["episode_index"][offset].as_py(),
                "episode_index",
            )
            begin = _integer(
                columns["dataset_from_index"][offset].as_py(),
                "dataset_from_index",
            )
            end = _integer(
                columns["dataset_to_index"][offset].as_py(),
                "dataset_to_index",
            )
            length = _integer(
                columns["length"][offset].as_py(), "length")
            if index != len(episodes) or begin != expected_begin \
                    or end <= begin or length != end - begin:
                raise ValueError(
                    "LeRobot Episode %d has inconsistent index, range, "
                    "or length." % len(episodes))
            task_names = _episode_task_names(metadata, index, columns["tasks"][offset].as_py())
            task_indices = _episode_task_indices(task_names, metadata["task_indices"], index)
            video_values = {}
            for field, fps in video_rates.items():
                prefix = "videos/%s/" % field
                chunk_index = _integer(
                    columns[prefix + "chunk_index"][offset].as_py(),
                    prefix + "chunk_index",
                )
                file_index = _integer(
                    columns[prefix + "file_index"][offset].as_py(),
                    prefix + "file_index",
                )
                if chunk_index < 0 or file_index < 0:
                    raise ValueError(
                        "LeRobot Episode video indices must be non-negative.")
                from_timestamp = columns[
                    prefix + "from_timestamp"][offset].as_py()
                to_timestamp = columns[
                    prefix + "to_timestamp"][offset].as_py()
                if isinstance(from_timestamp, bool) \
                        or not isinstance(from_timestamp, numbers.Real) \
                        or isinstance(to_timestamp, bool) \
                        or not isinstance(to_timestamp, numbers.Real):
                    raise ValueError(
                        "LeRobot Episode video timestamps must be numeric.")
                from_timestamp, to_timestamp = float(from_timestamp), float(to_timestamp)
                try:
                    _validate_video_timestamp_range(from_timestamp, to_timestamp, fps, length, field)
                except ValueError as error:
                    raise ValueError("Episode %d: %s" % (index, error)) from error
                video_values[field] = (
                    chunk_index, file_index, from_timestamp, to_timestamp,
                )
            data_file = None
            if data_files:
                data_file = tuple(columns[name][offset].as_py() for name in _EPISODE_DATA_COLUMNS)
            episodes.append(begin, end, task_indices, video_values, data_file=data_file)
            expected_begin = end
        yield table
        del table
    if len(episodes) != metadata["total_episodes"]:
        raise ValueError(
            "LeRobot metadata reports %d Episodes but %d were found."
            % (metadata["total_episodes"], len(episodes)))
    if expected_begin != metadata["total_frames"]:
        raise ValueError(
            "LeRobot Episode ranges cover %d frames but metadata reports %d."
            % (expected_begin, metadata["total_frames"]))
    metadata["episodes"] = episodes


def _source_episode_tables(metadata):
    source = metadata["source"]
    if source.file_io is not None:
        from pypaimon.multimodal.lerobot.source import _read_remote_parquet
        for path in metadata["episode_paths"]:
            yield _normalize_episode_tasks(_read_remote_parquet(source.file_io, path))
    else:
        for path in metadata["episode_paths"]:
            try:
                yield _normalize_episode_tasks(pq.read_table(path))
            except (OSError, ValueError, pa.ArrowException) as error:
                raise ValueError(
                    "Cannot read LeRobot Episode metadata %s: %s"
                    % (path, error)) from error


def _normalize_episode_tasks(table):
    schema = _normalize_episode_tasks_schema(table.schema)
    if schema == table.schema:
        return table
    index = schema.get_field_index("tasks")
    # A list of null elements is invalid task metadata. Empty lists merely
    # lack enough information for Parquet to infer the element type.
    if any(len(chunk.flatten()) for chunk in table.column(index).chunks):
        raise ValueError("LeRobot Episode tasks contains null task labels.")
    field = schema.field(index)
    return table.set_column(index, field, table.column(index).cast(field.type))


def _metadata_root(dataset, source):
    if source.root is not None:
        return Path(source.root)
    root = getattr(dataset, "root", None)
    if root is None:
        raise ValueError(
            "Cannot resolve cached LeRobot metadata for %s." % source.path)
    return Path(root)


def _task_indices(tasks_table, total_tasks):
    if total_tasks == 0:
        return {}
    from pypaimon.multimodal.lerobot.source import _pandas_index_column
    label_column = _pandas_index_column(tasks_table.schema, "task")
    records = tasks_table.select([
        "task_index", label_column
    ]).to_pylist()
    seen = [False] * total_tasks
    by_name = {}
    for record in records:
        index = _integer(record.get("task_index"), "task_index")
        task = record[label_column]
        if index < 0 or index >= total_tasks \
                or not isinstance(task, str) or not task \
                or seen[index]:
            raise ValueError("LeRobot task metadata is invalid: %s" % record)
        if task in by_name:
            raise ValueError("LeRobot task metadata repeats task %r." % task)
        by_name[task] = index
        seen[index] = True
    if not all(seen):
        raise ValueError(
            "LeRobot task metadata does not cover [0, %d)." % total_tasks)
    return by_name


def _subtask_indices(subtasks_table, info):
    has_feature = "subtask_index" in info["features"]
    if subtasks_table is None:
        return None
    if not has_feature:
        raise ValueError(
            "LeRobot meta/subtasks.parquet requires a subtask_index feature.")
    if "subtask_index" not in subtasks_table.column_names:
        raise ValueError(
            "LeRobot subtask metadata is missing subtask_index.")
    from pypaimon.multimodal.lerobot.source import _pandas_index_column
    label_column = _pandas_index_column(subtasks_table.schema, "subtask")
    records = subtasks_table.select([
        "subtask_index", label_column
    ]).to_pylist()
    for expected, record in enumerate(records):
        label = record[label_column]
        if _integer(record.get("subtask_index"), "subtask_index") \
                != expected or not isinstance(label, str) or not label:
            raise ValueError(
                "LeRobot subtask metadata must provide ordered numeric and "
                "text mappings for [0, %d)."
                % subtasks_table.num_rows)
    return range(subtasks_table.num_rows)


def _json_value(value):
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    as_py = getattr(value, "as_py", None)
    if callable(as_py):
        return _json_value(as_py())
    tolist = getattr(value, "tolist", None)
    if callable(tolist):
        return _json_value(tolist())
    item = getattr(value, "item", None)
    if callable(item):
        return _json_value(item())
    raise TypeError("LeRobot metadata contains a non-JSON value: %r" % value)


def _dataset_fps(value):
    if isinstance(value, numbers.Real) and not isinstance(value, numbers.Integral):
        try:
            integer = int(value)
        except (ValueError, OverflowError):
            pass
        else:
            if value == integer:
                value = integer
    return _positive_integer(value, "fps")


def _positive_integer(value, name):
    result = _integer(value, name)
    if result <= 0:
        raise ValueError("LeRobot metadata %s must be positive." % name)
    return result


def _integer(value, name):
    item = getattr(value, "item", None)
    if callable(item):
        value = item()
    if isinstance(value, bool) or not isinstance(value, numbers.Integral):
        raise ValueError("LeRobot metadata %s must be an integer." % name)
    return int(value)
