---
title: "LeRobot Datasets"
description: "Import a LeRobot Dataset v3 table group, capture frames directly, or train from retained data."
---

<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# LeRobot Datasets

Import a LeRobot Dataset v3 table group, [scan Episodes](#scan-lerobot-episodes),
capture frames directly, or train from retained data. These workflows use a `conn` from
[Multimodal Tables](./multimodal-tables#connect).

## Data model

A LeRobot dataset contains frame data, Episode boundaries, and metadata shared
by the source dataset. Paimon represents these at three granularities. For
`load_from_lerobot(table_name="robot_data", ...)`, the name is a table-group
prefix:

| Table | One row represents | Contents |
| --- | --- | --- |
| `robot_data_datasets` | One source dataset | Feature definitions, FPS, task/subtask vocabularies, and global statistics. |
| `robot_data_episodes` | One Episode in a source | Episode length, frame range, task labels, and source metadata extensions. |
| `robot_data_frames` | One frame in an Episode | Frame indices, timestamp, observations, actions, and image/video features. |

All three are [Data Evolution append tables](../multimodal-table/data-evolution)
with row tracking, no primary key, and `bucket=-1`. The indices below identify
LeRobot records; they are independent of Paimon's internal row IDs. These
relationships are used by the reader and do not declare database foreign keys.

The same three-table schema is used for one source and for a list of sources.

[![LeRobot metadata files map to the Dataset table, Episode Parquet maps to the Episode table, and frame Parquet plus media map to the Frame table. Dataset IDs and Episode indices relate the three tables.](/img/lerobot-data-model.svg)](/img/lerobot-data-model.svg)

### Dataset fields

`robot_data_datasets` has one row for each source, even when multiple sources
have the same label. UUIDv7 values retain the order of serial imports and appends.

| Field | Paimon type | Meaning |
| --- | --- | --- |
| `id` | `STRING` | UUIDv7 assigned to this source; referenced by frame and Episode `dataset_id`. |
| `name` | `STRING`, nullable | Optional label supplied through `dataset_name`; omitted names are null. |
| `info` | `STRING` | JSON containing the source's original `meta/info.json`, including `features`, `fps`, robot type, and counts. FPS is not a separate column. |
| `tasks` | `ARRAY<ROW<task_index BIGINT, task STRING>>` | Source-local task IDs and their text from `meta/tasks.parquet`. |
| `subtasks` | `ARRAY<ROW<subtask_index BIGINT, subtask STRING>>`, nullable | Optional source-local subtask IDs and text from `meta/subtasks.parquet`. |
| `stats` | `STRING`, nullable | Source-level feature statistics as JSON; null when `meta/stats.json` is absent. |
| Extra text columns | `STRING` or `MAP<STRING, STRING>`, nullable | Columns declared by [extra dataset text fields](#extra-dataset-text-fields). |

Decode `info` and `stats` with `json.loads`. `tasks` and `subtasks` are typed
arrays of records, not JSON strings. No separate info, task, subtask, or global
stats tables are created.

### Episode fields

`robot_data_episodes` preserves source-local Episode IDs and frame ranges.
Fields without `/` retain their source Arrow types; integer widths are not
forced to `BIGINT`.

| Field | Representation | Meaning |
| --- | --- | --- |
| `dataset_id` | `STRING` | Source UUID referencing `_datasets.id`. |
| `episode_index` | Source integer type | Episode number within that source, starting at 0. |
| `dataset_from_index` | Source integer type | Inclusive start of the Episode's source-local frame `index` range. |
| `dataset_to_index` | Source integer type | Exclusive end of that frame range. |
| `length` | Source integer type | Number of frames; equals `dataset_to_index - dataset_from_index`. |
| `tasks` | Source task-label list | Task texts used by the Episode, rather than frame task IDs. |
| `meta`, `data`, `videos`, `stats` | `VARIANT` columns | Grouped source fields describing metadata locations, data shards, per-camera video locations/timestamps, and per-Episode feature statistics. Empty groups are `{}`. |
| Other source fields | Source type, or a `VARIANT` for a `/` prefix group | Custom Episode metadata, such as quality labels or camera calibration. |

A field such as `data/chunk_index` becomes the
`"chunk_index"` key inside `_episodes.data`. A field such as
`videos/observation.images.front/from_timestamp` becomes the
`"observation.images.front/from_timestamp"` key inside `_episodes.videos`.
Likewise, `camera_intrinsics/head_left` becomes the `"head_left"` key in a
`camera_intrinsics` VARIANT column. Episode `stats` is grouped by feature and then
statistic, for example `{"action":{"mean":[0.1,0.2]}}`.
In Python, decode a scanned VARIANT value with
`GenericVariant.from_arrow_struct(value).to_python()`.

These data/video locations describe the original LeRobot files. Paimon reads
the imported media through the frame table's BLOB values.

### Frame fields

`robot_data_frames` derives its feature columns from `info.features`. Feature
names, including dots such as `observation.state`, remain column names.

| Field | Paimon type | Meaning |
| --- | --- | --- |
| `dataset_id` | `STRING` | Source UUID referencing `_datasets.id`. |
| `index` | `BIGINT` | Frame position within the original source, across all its Episodes. |
| `episode_index` | `BIGINT` | Episode containing this frame, within the same source. |
| `frame_index` | `BIGINT` | Frame position within the Episode; restarts at 0 for each Episode. |
| `timestamp` | `FLOAT` or `DOUBLE`, matching the source dtype | Seconds from the Episode's start, consistent with `frame_index / fps` for that source. |
| `task_index` | `BIGINT` | ID resolved through that source's `_datasets.tasks`. |
| `subtask_index` | `BIGINT`, nullable, when declared | ID resolved through that source's `_datasets.subtasks`; null means no subtask label. |
| Feature columns | Scalars, `ARRAY`, or `BLOB` | Observations, actions, and other features, mapped as described below. |

Within a table group, `(dataset_id, index)` identifies a frame and
`(dataset_id, episode_index)` identifies an Episode. Task/subtask IDs are
also scoped to a source. For example, two sources can both contain frame
`index=0`, Episode `episode_index=0`, and task `task_index=0` with different
task texts; `dataset_id` keeps them distinct. The training reader derives
continuous sample positions at read time without rewriting the stored IDs.

### Mapping the native LeRobot v3 format

The importer reads the Parquet/MP4 layout described by the
[LeRobot Dataset v3 format](https://huggingface.co/docs/lerobot/lerobot-dataset-v3).
File paths below are relative to each source root; data/video path templates
come from `meta/info.json`.

| LeRobot source | Paimon destination | Mapping |
| --- | --- | --- |
| `meta/info.json` | `_datasets.info` and frame schema | Retain the original source info as JSON; derive frame feature columns from `features`. |
| `meta/tasks.parquet` | `_datasets.tasks` | Retain source-local ID-to-text mappings; frames keep `task_index`. |
| Optional `meta/subtasks.parquet` | `_datasets.subtasks` | Retain subtask mappings; declared frame `subtask_index` values may be null. |
| Optional `meta/stats.json` | `_datasets.stats` | Store source-level statistics as JSON. |
| `meta/episodes/**/*.parquet` | `_episodes` | Keep one row per Episode, its frame range, and extensions; group `/` fields as described above. |
| `data/**/*.parquet` | `_frames` | Write one row per source frame, preserving its indices and feature names. |
| Image feature bytes or referenced images | Image `BLOB` columns in `_frames` | Store compressed image bytes. |
| MP4 files under `videos/` | Video `BLOB` columns in `_frames` | Copy shared video data into Paimon and associate each logical frame with its video sample; the default import does not decode every frame into an image. |

Scalar features with shape `[]` or `[1]` become scalar columns. Larger numeric
shapes become `ARRAY` columns, nested for multiple dimensions. For example,
`action` with `dtype="float32", shape=[6]` becomes `ARRAY<FLOAT>`. Feature
shape, dtype, and dimension names are retained in column metadata. Images and
videos become `BLOB`, so each camera remains a feature column rather than a
separate Paimon table. See [video import options](#load-lerobot-dataset-v3)
for optional Episode remuxing.

## Load LeRobot Dataset v3

`load_from_lerobot` imports a local directory, FileIO URI, or Hugging Face
repository into the [three-table model](#data-model) above.
`timestamp` accepts `float32` or `float64` with shape `[1]`. Each Dataset keeps
its source dtype in `_datasets.info`. With schema evolution enabled, mixing
these timestamp types widens the frame column to `DOUBLE`.

Frames with a null `subtask_index` are imported. Readers preserve null indices;
DataLoader batches use a validity mask for missing indices (see training below).

`meta/subtasks.parquet` is optional. Without it, numeric IDs are preserved and
samples omit `subtask`. Single-source subtask statistics are retained;
multi-source views with unresolved IDs omit the global subtask vocabulary and
statistics.

The frame table's `pypaimon.lerobot.<component>-table` options identify the
components created.

```shell
pip install 'pypaimon[lerobot]'
```

Python 3.10–3.11 uses LeRobot 0.4.x; Python 3.12+ uses LeRobot 0.7.x.

```python
conn.load_from_lerobot(
    table_name="robot_data",
    source="/data/lerobot_dataset",
    dataset_name="dataset_a",  # Optional source label.
    tag_name="initial-import",  # Optional: tag all imported component snapshots.
)
```

The default import returns `None` on success. Omitting `tag_name` imports the tables
without creating tags. The importer requires a non-empty source.
An existing target is an error by default.

Pass an ordered list to merge sources into one table group. `robot_merged` is
just an example prefix; choose any unused name:

```python
conn.load_from_lerobot(
    table_name="robot_merged",
    source=["oss://bucket/dataset_a", "oss://bucket/dataset_b"],
    dataset_name=["dataset_a", "dataset_b"],
)
```

Each source retains its own `_datasets` row and original Episode statistics.
`dataset_name` accepts a string for one source or a list/tuple with one label per
source in input order. Omitted names are null, and duplicate labels do not merge
sources. [Dataset fields](#dataset-fields) describes the retained source metadata.

Grouped Episode fields must use JSON-native Arrow types: null, boolean, integer,
floating point, string, list, or struct, including nested combinations.
Binary, temporal, decimal, map, and extension types in these source groups are
rejected before any target table is created. Episode fields without `/` retain
their original names and Paimon-supported Arrow types as columns in `_episodes`;
unsupported types are rejected before table creation.
Training metadata reads only Episode controls; query `_episodes` for extensions.
Episode statistics retain the original source values, including quantiles.
Combined training reads use the derived control statistics when available and fall back
to Episode statistics for older tables. Episode `tasks` retains its order and
duplicates; frames may use a subset of those tasks. Repeated task/subtask text
in a source vocabulary is rejected to avoid ambiguous frame IDs.

Sources may use different robot types and frame rates. Each source retains its
original feature definitions in `_datasets.info`. See
[training](#train-with-paimon-lerobot-data) for source selection and combined reads.

### Preview an import

`dry_run=True` runs the same metadata and schema checks as a normal import.
For video features, preflight checks the Episode metadata interval against the
Episode's frame count and FPS.
Use it with `load_from_lerobot` or `append_to_lerobot`. The default is
`dry_run=False`.

```python
plan = conn.append_to_lerobot(
    "robot_merged",
    ["oss://bucket/dataset_c", "oss://bucket/dataset_d"],
    dry_run=True,
)
print(plan["total_frames"])
print(plan["tables"]["frames"]["changes"])
```

The plan is a JSON-serializable dictionary. It includes the incoming Dataset,
Episode, and frame counts, plus the three target table identifiers. For a new
group it lists planned columns and types. For an append it lists the schema
changes, such as column additions and numeric widening. Invalid metadata or
incompatible schemas raise the same errors in both modes.

A preview leaves the catalog and target tables untouched and submits no Ray
tasks. Task dictionary repair can read source Parquet data. A successful preview
checks the metadata and proposed schema. The import still checks write access,
frame contents, and video files when it executes.

### Schema evolution

`schema_evolution=True` is the default. The importer plans the union of source
columns before creating `_frames`, `_episodes`, and any declared extra
`_datasets` columns. Episode fields with `/` are grouped by prefix into VARIANT:
`camera_intrinsics/head_left` becomes the `head_left` key in
`_episodes.camera_intrinsics`. Other Episode fields retain their Arrow types.
For appends, it compares the incoming columns with the existing table group and
adds new nullable columns. Existing rows read as null in those columns; incoming
rows receive nulls for omitted optional columns. Existing optional columns are
made nullable when necessary. All three component schemas are checked before
catalog changes, and existing field IDs are preserved.
Existing table groups with JSON `STRING` Episode columns must be re-imported to
use the new VARIANT schema; append does not change those column types in place.
Missing columns receive typed nulls. Optional columns become nullable; source
indices, timestamps, task indices, and required Episode controls remain required.
Common columns must have compatible storage types. Frame columns can widen from
`INT` to `BIGINT` or `FLOAT` to `DOUBLE`, including these conversions on
one level of `ARRAY` elements. This applies to the corresponding declared
LeRobot dtypes. Existing B-tree or bitmap indexes on a widened column must be
removed before the append. Other type changes are rejected.

```python
conn.load_from_lerobot(
    table_name="robot_all",
    source=["/data/dataset_a", "/data/dataset_b"],
    schema_evolution=True,  # Optional; this is the default.
)
```

For example, sources with `action, temperature` and `action, pressure` produce
`action, temperature, pressure`. Rows from the first source have null pressure;
rows from the second have null temperature. The training reader reconstructs
`meta.info.features` as the union of the original info stored in `_datasets`;
feature statistics combine only sources with that feature.

Import and append preserve each Dataset's source statistics in `_datasets.stats`.
A missing `meta/stats.json` is stored as null. Datasets with and without statistics
can share a table group. Validation of statistical summaries takes place when
the reader needs to merge them.
Statistics for the frame, Episode, task, and subtask IDs used for training
are derived from the imported frames.

With `schema_evolution=False`, the first source defines the columns. Later
sources may omit optional columns, which still receive nulls, but adding a column
is rejected. For appends, the existing tables define the allowed columns instead
of the first incoming source. `schema_evolution=False` disables numeric widening.

Each source retains its feature definitions and statistics in `_datasets`.
For a group with differing tensor shapes or component names, use
`PaimonLeRobotDataset(table, dataset_index=N)` to read one source. This uses
the selected Dataset's feature shapes, names, and statistics while preserving
source-local frame indices and Episode IDs. Both source and whole-group
training reads return widened numeric columns in the table's dtype. The
source dtype remains available in `_datasets.info`. LeRobot 0.7 Multi reads
exclude incompatible features; the legacy combined view requires compatible
feature definitions.

Readers return `None` for missing features. The built-in training batch reader
keeps columns containing missing features as lists with `None` entries; fully
populated features retain their tensor behavior. Select compatible sources or
handle these missing entries when supplying inputs to a model.

### Extra dataset text fields

`extra_dataset_fields` maps new `_datasets` column names to file paths or glob
patterns relative to each source root. The same mapping applies independently to
every source. UTF-8 `.json`, `.txt`, `.md`, `.yaml`, `.yml`, `.jsonl`, `.ndjson`,
`.csv`, and `.tsv` files are supported, including uppercase suffixes. Contents
remain verbatim text, including whitespace and line endings; they are not parsed
as JSON, YAML, or tables.

```python
conn.load_from_lerobot(
    table_name="robot_all",
    source=["/data/dataset_a", "/data/dataset_b"],
    dataset_name=["dataset_a", "dataset_b"],
    extra_dataset_fields={
        "config": "config/*.json",
        "notes": "notes.md",
    },
)
```

A literal file path creates a `STRING` column. A glob creates a
`MAP<STRING, STRING>` column, even when it matches only one file. Map values are
file contents. Keys are relative to the directory prefix before the first glob
component, with the final suffix removed. For example, `config/model_a.json`
matched by `config/*.json` has key `model_a`, accessed in SQL as
`config['model_a']`. Recursive patterns such as `config/**/*.json` retain nested
directories in keys: `config/nested/model_a.json` has key `nested/model_a`.

Missing extra files and empty globs produce null values, with their declared
`STRING` or `MAP<STRING, STRING>` column types retained. Unsupported
suffixes, invalid UTF-8, paths outside the source root, duplicate keys after
removing suffixes, and names that overwrite standard `_datasets` columns are
rejected before creating target tables. Training readers project only required
source metadata and skip extra text columns.

Append another Dataset to an existing source-local group with `append_to_lerobot`.

```python
conn.load_from_lerobot("robot_merged", ["/data/source_a", "/data/source_b"])
conn.append_to_lerobot("robot_merged", "/data/source_c", tag_name="after-append")
```

The target must be a complete LeRobot table group. Empty precreated groups with
compatible schemas and companion-table options accept
`load_from_lerobot(..., append=True)`. Table options are set during creation.
All three tables require `row-tracking.enabled=true`.
Serialize writes to a group because its three tables commit separately.
Pass a source list to prepare multiple sources in one Ray call.

If source C adds `humidity`, the append adds that column to `_frames`, keeps A
and B, and reads their humidity values as null. New `extra_dataset_fields` columns
are added to `_datasets` in the same way; omitted extra fields receive nulls.
Pass `schema_evolution=False` to `append_to_lerobot` to reject new columns and
numeric widening. A table handle opened before widening reads new files using
its original column types. For example, reading a `BIGINT` as an `INT` keeps
only the low 32 bits. Reopen the table to read the full values, or use the
original snapshot or a Tag to read the data as it was before the append.

To append Episodes to one existing Dataset, pass its UUID:

```python
conn.append_to_lerobot("robot_merged", "/data/new_episodes", dataset_id=dataset_id)
```

`dataset_id` is the destination `_datasets.id`. Episode appends keep its UUID
and name, continue local indices, and update labels and statistics. FPS, robot
type, and feature contracts must match; only full train splits are supported.
If both sides lack a subtask vocabulary, raw IDs are preserved. A vocabulary
on only one side is rejected. Repeating a successful call adds the Episodes again. `dry_run` applies only to Dataset imports.

Serialize writes per group: the three tables commit separately. An interrupted
append keeps snapshot tags and blocks further appends. Stop writers and confirm
that outstanding catalog commits have finished before calling
`conn.recover_lerobot_append("robot_merged", commits_resolved=True)`.
Recovery uses retained snapshot tags, preserves published appends and added columns,
and does not repair concurrent writes. Check Dataset totals before retrying a call
whose response was lost; it may already have succeeded. For Dataset appends,
compare Dataset IDs instead. Published component tags remain until the next append
pins its baseline. Empty precreated groups retain initial-import recovery.
For interrupted legacy imports without tags, recovery checks retained snapshots
and matching unpublished Dataset IDs in both component tables before rollback.
Tag names starting with `__paimon_lerobot_` are reserved. Existing legacy
`__paimon_lerobot_append_pending` tags require manual inspection; recovery
leaves them untouched because their ownership is unknown.

Upgrade all writers before the first Episode append; downgrading afterward is
unsupported because Dataset metadata is overwritten. Incomplete feature statistics
or quantile sets are rejected before writing. Quantiles follow LeRobot 0.7: take the minimum for q ≤ 50 and maximum for q > 50.
These are bounds across input summaries, not exact global quantiles.

For FileIO URIs, pass credentials through `source_options`:

```python
conn.load_from_lerobot(
    table_name="robot_data",
    source="oss://source-bucket/lerobot_dataset",
    source_options={
        "fs.oss.endpoint": "oss-cn-hangzhou.aliyuncs.com",
        "fs.oss.accessKeyId": "SOURCE_ACCESS_KEY_ID",
        "fs.oss.accessKeySecret": "SOURCE_ACCESS_KEY_SECRET",
    },
)
```

For distributed import, install `pypaimon[ray,lerobot]` on each worker:

```python
import ray

ray.init(address="auto")
conn.load_from_lerobot(table_name="robot_data", source="oss://source-bucket/lerobot_dataset",
                       parallelism=8)
```

The default `parallelism=1` uses one process. With an integer greater than one,
Ray partitions each source into up to that many contiguous Episode ranges and
applies the same limit to the number of outstanding tasks across all sources.

With `parallelism="auto"`, the SDK estimates one task per about 4 GiB of
source data. It counts each referenced Parquet and video file once, including
files shared by several Episodes. If source sizes are unavailable, it estimates
a task per million frames.
Set `max_parallelism` to the maximum number of running and queued tasks across
the sources in one import. The default limit is 16.
For example, `parallelism="auto", max_parallelism=8` can run hundreds of tasks
with only eight outstanding at a time.

Ray splits at Episode boundaries and balances frame counts. With
`write.lerobot.remux-episodes=false`, it favors cuts that share fewer source
MP4s across tasks. Each task requests one logical CPU and reuses files within
its range.
Workers need source and target storage access. Pass OSS `source_options` as
above. Ray accepts FileIO URIs or
shared directories, not Hub IDs. Keep the source unchanged during import.
Failed imports may leave partial tables; retry with a new name.

Before training, finish any related data/metadata updates and pause writes to
this table group. Pass the same name used for `load_from_lerobot` or
`PaimonLeRobotWriter` to create a common tag over the component snapshots:

```python
tag = "train-2026-09-07"
snapshots = conn.create_lerobot_tag("robot_data", tag)
frames = conn.get_table("robot_data_frames").scan(tag_name=tag).to_arrow()

# Companion tables are ordinary Paimon tables, read with the same tag.
datasets_table = conn.catalog.get_table("default.robot_data_datasets").copy(
    {"scan.tag-name": tag})
builder = datasets_table.new_read_builder()
dataset_rows = builder.new_read().to_arrow(builder.new_scan().plan().splits())

import json
info = json.loads(dataset_rows["info"][0].as_py())
```

`create_lerobot_tag` returns component names mapped to snapshot IDs; these IDs
may differ across tables. Later appends do not change tagged reads. Read every
required component (including training statistics) through the same tag, and
never fall back to latest if a tag is missing.

Cross-table tagging is not atomic. Use a tag only after the creation call
succeeds. A failure may leave partial tags; retry with writes still paused and
unchanged snapshots, or choose a new name after repairing the group. Existing
tags are never moved to different snapshots. Retain or delete component tags
together, and keep writers paused until the call returns.

Scalars map to scalar types, numeric tensors to `ARRAY` (nested for higher ranks),
and images to `BLOB`. Tensor shapes remain in the feature metadata; images keep
their compressed bytes. Previously imported `VECTOR` features remain readable.

Video features map to `BLOB`. Original MP4 payloads are reused across Episodes
within a writer; a size threshold alone does not roll a shared video at each
Episode boundary. Normal-data and vector size limits, and explicit row limits,
still apply at Episode boundaries. Imports require a bucket-unaware table. Use
`VideoFrameCollator` for scans or `PaimonLeRobotDataset` for training.

The `write.lerobot.remux-episodes` option controls video writes:

- `false` (default) copies MP4s owned by one task whole. For an MP4 shared
  across Ray tasks, each task remuxes the range from its first requested video
  timestamp to its last into one temporary MP4. The task's Episodes share that
  clip through their frame indexes. If the clip cannot safely preserve the
  requested frames, the task copies the source MP4 whole. Ray removes temporary
  clips after use.
- `true` remuxes each Episode into its own MP4, with a 64 MiB and 65,536 packet
  limit per clip.

Remux requires PyAV 14.2+ and copies encoded packets. It retains decoding
dependencies and stops at the first following keyframe when all requested
frames are available. Frame timestamps must match the source video. Remux uses
a 1 MiB input buffer and retains up to 64 MiB of remote source blocks per writer
for reuse across adjacent Episodes.

## Scan LeRobot Episodes

Use `conn.scan_lerobot_episodes()` to read one row per Episode. Pass the group
prefix used for import. The scan resolves the frames table and its managed
companion tables. For older groups without managed links, it looks for
`<prefix>_episodes` and `<prefix>_datasets` in the same database.

```python
views = ["observation.images.overhead", "observation.images.wrist"]
scan = conn.scan_lerobot_episodes(
    "robot_merged",
    dataset_name="dataset_a",
    episodes=[0, 7],
    video_columns=views,
).select(["episode_index", "tasks"])

# Collect a small selection or consume it as Arrow record batches.
table = scan.to_arrow()
with scan.to_arrow_batch_reader(batch_size=128) as reader:
    for batch in reader:
        print(batch.num_rows)

# Inspect the first selected camera and bind its clip to the frames table.
from pypaimon.multimodal import VideoClipDescriptor

descriptor = VideoClipDescriptor.from_struct(table[views[0]][0])
with descriptor.bind(conn.get_table("robot_merged_frames")) as clip:
    print(clip.first_frame.frame_index, clip.frame_count)
```

Each execution reads the selected rows again. The first execution pins the
three snapshots for the lifetime of the scan. Create a new scan for newer
data. For a repeatable group read, pass a common `tag_name` created after
import, or a `snapshot_ids` mapping with IDs for `frames`, `episodes`, and
`datasets`. These reads resolve companion table names from the selected frames
snapshot. Without an explicit version each table resolves independently.

- Choose one source by `dataset_id`, exact unique `dataset_name`, or
  zero-based `dataset_index` in dataset ID order. A single source needs no selector.
- Episode indices are local to the source. Omit `episodes` to read all Episodes.
  An empty list returns an empty result. Row order is unspecified.
  The local reader checks `episode_index` for duplicates across batches even when
  the projection omits it. A streaming reader reports duplicates as it
  encounters them and missing requested indices at the end of the scan.
- Skip the projection to keep all original Episode fields. A projection keeps
  exactly the named metadata columns in order. Include identifiers explicitly
  when needed. Use `select([])` for video columns alone.
- Each requested camera adds a column with its original frame field name.
  A clip is an Arrow struct with a serialized `first_frame` descriptor
  (binary) and `frame_count` (int64). The existing `videos` metadata field
  retains its value. Exclude conflicting metadata columns with `select()`.
- Omit `video_columns` to read only Episode metadata. With videos, the reader
  resolves all requested views in bounded windows. Each view must cover the
  complete Episode in one MP4. The local streaming reader returns at most
  `batch_size` rows per batch. Close the reader when stopping early.

On Data Evolution frame tables with row tracking, the reader can use BTree
indexes on `dataset_id` and `index` to locate the source-local interval
`[dataset_from_index, dataset_to_index)`. It checks each key and physical row
ID before building clip descriptors from the video indexes. If the indexes
are unavailable, coverage is incomplete or the rows are out of order, it
reads the matching frame rows. Keep the Episode boundaries and frame
numbering from the same import.

Local scans require only the base PyPaimon dependencies. The scan reads
metadata and video indexes without decoding video, signing URLs or creating
temporary copies. Binding a descriptor gives you a `VideoClip`. Its existing
format and keyframe requirements apply when you materialize a clip.
With `pypaimon[video]`, call [`clip.iter_frames()`](./video#decode-frames-from-a-video-clip)
inside the context manager to decode the selected Episode directly.
For distributed execution use [`scan.to_ray()`](./ray-data#read-lerobot-episodes).

## Export a LeRobot Dataset

Export one Dataset to an existing Object Table. Pass the table-group prefix
(`PaimonLeRobotWriter` groups use the Frames table name). For groups with
multiple Datasets, select one by `_datasets.id`; use `tag_name` for a fixed snapshot.

```python
conn.export_to_lerobot(
    "robot_merged", output_table="exports",
    version="v2.1", dataset_id="<Dataset UUID>",
)
```

Supported versions: `v2.0`, `v2.1`, `v3.0`. Video export requires PyAV in every
version. V3 copies encoded MP4s; v2 re-encodes per-Episode MP4s without depth or audio.
Task and subtask IDs must be contiguous from zero; sparse vocabularies are rejected.
V3 preserves null `subtask_index` values. LeRobot 0.4.4 cannot read those frames
when a subtask dictionary is present.
The exporter writes to `<Object Table>/<dataset_id>/` and rejects an existing
directory. Run only one exporter per Dataset ID at a time; use a different Object
Table for another export of the same Dataset.
Retry only after cleanup is confirmed. If an upload or rename result is uncertain, resolve
outstanding requests before checking `meta/info.json` and removing an unpublished
Dataset prefix; otherwise use another Object Table.

## Merge stored Datasets

Merge stored Datasets into one Dataset in a new group; sources remain unchanged.

```python
dataset_id = conn.merge_lerobot_datasets(
    "robot_merged", "robot_data_frames",
    dataset_ids=["<dataset-a-uuid>", "<dataset-b-uuid>"],
)
```

Omit `dataset_ids` to merge all in UUID order. Indices and task IDs are rebuilt.
Source versions, FPS, robot types, features, and Dataset extensions must match.
Pause source writes or set `source_tag`.
If any subtask vocabulary is missing, subtask IDs stay source-local and the
result has no subtask vocabulary.
Feature quantiles use count-weighted source summaries.
Numeric summaries must cover every source frame; sampled media summaries must
cover every source Episode. Keep destination tables exclusive during the merge.
Failed merges abort unpublished files but retain created tables. Inspect the
destination before removing it or retry with a new name.

### Keep normalization consistent after a merge

With LeRobot 0.7, the same frames can give different inputs to an ACT policy
using `QUANTILES`. For `q01` and `q99`, LeRobot takes the lowest source `q01`
and the highest source `q99`. A Paimon merge averages each quantile by sample
count. Both the merged Dataset and its v3 export carry those weighted values.

To reproduce a run, reuse its saved statistics. If the run used LeRobot's
aggregate statistics for **all** sources, you can recover them from the
original tagged group. This example assumes each source has statistics and
your ACT configuration `cfg` uses quantiles for state and action only.

```python
from contextlib import closing

from lerobot.policies.act import make_act_pre_post_processors
from pypaimon.multimodal import PaimonMultiLeRobotDataset

source_tag = "original"
table = conn.get_table("robot_data_frames")
with closing(PaimonMultiLeRobotDataset(table, tag_name=source_tag)) as sources:
    stats = {key: sources.stats[key] for key in ("observation.state", "action")}

conn.merge_lerobot_datasets(
    "robot_train", "robot_data_frames", source_tag=source_tag, tag_name="s1"
)
preprocess, postprocess = make_act_pre_post_processors(cfg, stats)
```

Use the same processors for training and evaluation, whether reading
`robot_train_frames` at `s1` or loading its export. For a subset merge, use
statistics from just the selected sources. Filtering Episodes on a Multi
reader still exposes full source summaries.

For a new run with a held-out split, compute statistics from the training
frames only. Count each frame once. For an action window starting at the
current frame, use `batch["action"][:, 0]` to exclude future and padded
actions. Save the statistics with the run and reuse them on the held-out split.

## Capture LeRobot frames directly into Paimon

`PaimonLeRobotWriter` implements the write-side surface used by LeRobot's
recording loop without first creating a LeRobot Parquet/image dataset. Pass the
same user feature mapping that would be passed to `LeRobotDataset.create`.
The writer adds the standard `timestamp`, `frame_index`, `episode_index`,
`index`, and `task_index` features itself.

The writer creates three tables: the named frame table, `<table>_episodes`,
and `<table>_datasets`. The Dataset row stores info, statistics, task labels,
and optional subtask labels; it is updated when new Episodes are committed.

```python
from pypaimon.multimodal.lerobot import PaimonLeRobotWriter

writer = PaimonLeRobotWriter(
    conn,
    "recorded_frames",
    fps=30,
    features=dataset_features,
    # Required for a new table when features includes subtask_index:
    # subtasks=["approach object", "grasp object"],
)

# LeRobot's record_loop only needs writer.fps, writer.features, and
# writer.add_frame(frame), so the writer can be passed as its dataset argument.
record_loop(..., fps=30, dataset=writer)
writer.save_episode()

# Optional durability/visibility boundary before finalize.
writer.flush()
writer.finalize()
```

Like native LeRobot, `add_frame` requires every declared user feature plus a
string `task`, and rejects caller-provided generated fields. Numeric features
must be NumPy arrays (Torch tensors are converted) with the declared dtype and
shape. Image dimension names may declare CHW or native HWC layout; image values
may be CHW, HWC, or PIL. Images are encoded as PNG bytes and stored in Paimon
`BLOB` columns; no LeRobot data directory or MP4 is created. `video` features
remain unsupported. Task and optional subtask text are stored in the Dataset
row; frames retain only their indices. Each frame supplies its declared NumPy
`subtask_index` when present.
Subtask labels must be non-empty and unique, and frame indices must reference
that ordered vocabulary. On resume, the writer restores the vocabulary from
the existing table; an explicitly supplied vocabulary must match it exactly.

When `save_episode()` accepts an episode, the writer uses LeRobot's native
statistics implementation to calculate `min`, `max`, `mean`, `std`, `count`,
`q01`, `q10`, `q50`, `q90`, and `q99` for every non-string feature. Flattened
episode statistics are appended to the episodes table. Image statistics use
the encoded PNG frames and LeRobot's sampling, downsampling, CHW, and `[0,1]`
normalization rules. Each flush aggregates the accepted episode statistics and
replaces the Dataset row's global statistics; it does not rescan frame data.
Resume reuses global statistics when their saved convention matches the running
LeRobot version; otherwise it rebuilds them from stored Episode statistics and lengths.
Historical Episode rows are unchanged. Reaggregation does not repair older errors
such as LeRobot 0.4.4's incorrect image variance; repairing them requires frame data.
Writing with LeRobot 0.7 upgrades the Dataset metadata format. Older PyPaimon
writers cannot resume that format, even after switching LeRobot back to 0.4.

`save_episode` accepts the current episode and writes it to a long-lived Paimon
batch writer. The default `episodes_per_commit=-1` keeps all completed episodes
in that batch until `finalize()`. Set a positive threshold for periodic commits,
or call `flush()` at an operational boundary. Each flush indexes the new frame
rows for training lookups. `save_episode`, `flush`, and `finalize` always return
`None`. Calling `save_episode()` without any buffered frames raises
`ValueError`, matching native LeRobot.

Call `clear_episode_buffer()` before `save_episode()` to discard a re-recorded
episode without advancing frame or episode indices. Once `save_episode()`
accepts an episode, `clear_episode_buffer()` no longer affects it, even when the
batch has not yet been committed. `finalize()` rejects an unfinished episode
instead of silently dropping its frames.

The writer creates a missing table group and appends to an existing compatible
group. Before writing, it requires the root columns, order, Arrow types,
nullability, LeRobot feature metadata, managed options, companion schemas, and
component counts to match. On resume, new `index` and `episode_index` values
continue after the published metadata; task and subtask mappings come from the
Dataset row. The episode-local `frame_index` starts
again at zero. Snapshot properties retain only the next global frame and
episode indices; resume does not scan frame data.

Each flush appends Episodes, replaces the Dataset row, and commits frames last. Paimon
does not provide a transaction across these tables. A component commit
exception leaves the group result unknown, makes the writer terminal, and is
not automatically retried. Reopening validates the component state and rejects
a partial batch. Pause writes and use `create_lerobot_tag` before training to
pin one named snapshot on every component.

## Train with Paimon LeRobot data

For each feature in `delta_timestamps`, the dataset returns a boolean mask with
one entry per requested offset. A value of `True` means the window extended
past an episode boundary and the nearest frame was repeated.
For example, the last frame of an episode with action offsets `[0, 0.1, 0.2]`
at 10 FPS has the mask `[False, True, True]`.

The mask key follows the installed LeRobot API. Versions exposing
`lerobot.utils.constants.PAD_TIME` use `pad.time.action` for this example.
Older versions, including 0.7.1, use `action_is_pad`. Only one key is emitted.
This convention applies to indexing, `dataset.get_item()`, `dataset.get_items()`
and `dataset.to_dataloader()`.
If you pass an existing `PaimonDatasetReader` to `PaimonLeRobotDataset`,
direct calls to the reader still return `action_is_pad`.
For custom readers, put batch transformations such as action unit conversion
in `get_items()`. Both PyTorch's `DataLoader` and `dataset.to_dataloader()`
use this method for batched reads. The default `get_item()` also calls it.
If a requested mask key matches an existing feature, the LeRobot 0.7 adapter
raises `ValueError` at dataset construction to avoid overwriting that feature.

On LeRobot 0.7, use `dataset.get_raw_item(0)` on a single source when building
your own training windows, as in LeRobot's action tokenizer. With the offsets
above, `dataset[0]["action"]` contains three actions and
`dataset.get_raw_item(0)["action"]` contains only the first.
Positions are relative to the selected episodes. A list or slice returns a
dictionary of lists in request order. Raw frames retain `task_index` and omit
derived labels, padding masks and video columns. Stored images are decoded
without augmentation or depth unit conversion.

For datasets with `subtask_index`, `to_dataloader()` always returns integer
`subtask_index` tensors and matching boolean `subtask_index_is_valid` masks,
including time windows. Missing labels use `-1` with a false mask; individual
sample reads retain `None`. Only nulls are marked missing.
If a source feature uses the mask name, underscores are prepended until the name is unused.

**Breaking change for multi-source groups, including LeRobot 0.4.**
Replace `PaimonLeRobotDataset(table)` with `PaimonMultiLeRobotDataset(table)` to
read all sources. To read one source, pass `dataset_id` (UUID) or `dataset_index`
(UUID order) to `PaimonLeRobotDataset`. Its `index`, `episode_index` and
`episodes` now use source-local IDs.

On LeRobot 0.7, Multi keeps local IDs, adds `dataset_index`, and includes only
shared features with matching types, shapes, and ordered dimension names.
Depth images default to millimeters (`depth_output_unit="m"` for meters).
Depth videos are unsupported.

If source A has two Episodes, both examples select the first Episode of source B.

| Multi reader | Episode selection | Returned IDs |
|---|---|---|
| LeRobot 0.4 | `episodes=[2]` | Global |
| LeRobot 0.7 | `episodes={uuid_a: [], uuid_b: [0]}` | Source-local |

On 0.7, include every source UUID in the mapping. Use `[]` to skip a source.

```python
from pypaimon.multimodal import PaimonLeRobotDataset, PaimonMultiLeRobotDataset

table = conn.get_table("robot_data_frames")
dataset = PaimonLeRobotDataset(table, dataset_index=0, tag_name=tag)
# Multiple sources: dataset = PaimonMultiLeRobotDataset(table, tag_name=tag)
loader = dataset.to_dataloader(
    batch_size=32,
    shuffle=True,
    num_workers=4,
)
```

Single-source `to_dataloader` assembles video windows in shared worker batches.
Multi uses ordinary collation with nullable-label masks.

Single-source `meta.stats` uses source-local statistics; it is `None` if the
source has no Dataset statistics. On LeRobot 0.7, Multi exposes `stats`, aggregated
by LeRobot from source-local summaries on first access. Missing source statistics
raise on access; if all sources lack statistics, the result is `None`.
Frame reads remain available. For a held-out split, see
[Normalize using training Episodes only](#normalize-using-training-episodes-only).
For training with quantiles, see
[Keep normalization consistent after a merge](#keep-normalization-consistent-after-a-merge).

Without `tag_name`, the latest snapshots are used. Frame lookups use the BTree
on `index`; payloads remain lazy. Ordinary MP4 sample tables locate target frames and GOPs; other videos use the
TorchCodec/PyAV scan path. Set
`video_backend` to force either decoder. With `video_backend="torchcodec"`, supported
MP4 videos use timestamp seeks verified against their sample table and returned PTS.
Decoder replicas share read-only timelines; uniform timing is stored compactly.
Unsupported timelines or mismatched timestamps fall back to TorchCodec exact mode.

Frame lookups and reads use the selected table snapshot.

Set `table = table.copy({"read.video.max-open-decoders": "8"})` before
constructing the dataset to limit cached decoders per camera per worker (default: 16).
Each open decoder uses memory and a file handle, so usage grows with cameras and workers.
`read.video.decode-parallelism` limits concurrent video decodes across all cameras in each
Dataset worker (default: 16). Set it to 1 for serial decoding. Parallel decoding
applies to video windows without `image_transforms` and uses more CPU and memory.
To reduce remote requests when sampling small videos, enable whole-video prefetch:

```python
table = table.copy({"read.video.prefetch-max-bytes": str(32 * 1024 * 1024)})
```

Default: `0` (disabled). The budget covers cached video bytes per camera per worker;
when it is full, reads remain range-based. Prefetch may increase bytes read.
Decoded frames and temporary buffers use additional memory.

`read.video.codec-threads` controls FFmpeg threads per PyAV or indexed TorchCodec decoder (default: 1),
avoiding nested codec parallelism with multiple workers and concurrent videos.
Set it to 0 for automatic selection. TorchCodec exact-mode fallback uses its own defaults.

`read.video.decoders-per-payload` (default: 4) also splits single-video windows across
independent cached decoders, within those limits. Set it to 1 to disable this splitting;
the reader automatically reduces the decoder count when overlapping windows would add
more than 50% duplicate frame requests. Additional decoders can increase initialization
cost and repeated reads.

Subclass `PaimonDatasetReader` for a custom logical frame layout:

```python
from pypaimon.multimodal import PaimonDatasetReader, PaimonLeRobotDataset

class CustomDatasetReader(PaimonDatasetReader):
    def __init__(self, metadata, source, **kwargs):
        self._source = source
        super().__init__(
            metadata,
            file_io=getattr(source, "file_io", None),
            **kwargs,
        )

    def read_indices(self, indices, columns):
        return self._source.read_indices(indices, columns)

reader = CustomDatasetReader(
    metadata, source, delta_timestamps=delta_timestamps
)
dataset = PaimonLeRobotDataset(reader)
```

`source` exposes `read_indices` and optional `file_io`. Pass
`schema=source.schema` for eager schema validation. `PaimonDatasetReader`
reuses the standard Episode, delta-window, media, and Torch handling.

### Normalize using training Episodes only

Selecting `episodes` on a single-source `PaimonLeRobotDataset` limits the
frames you read. Its `meta.stats` still describes the full source, so changing
a held-out Episode can change the inputs to your policy. To fit normalization
on the training split, read the [Episode summaries](#scan-lerobot-episodes)
at the same tag as the frames.

This LeRobot 0.7 example uses a single source with float state and action
vectors recorded on every frame. The ACT configuration `cfg` uses `MEAN_STD`
for these two features. Use the same training Episode IDs and tag for the
scan and the training Dataset.

```python
import numpy as np
from lerobot.datasets.compute_stats import aggregate_stats
from lerobot.policies.act import make_act_pre_post_processors
from pypaimon.data.generic_variant import GenericVariant


def training_stats(conn, group, tag, train_ids):
    if not train_ids:
        raise ValueError("Select at least one training Episode")
    metrics = ("min", "max", "mean", "std", "count")
    scan = conn.scan_lerobot_episodes(group, tag_name=tag, episodes=train_ids)
    summaries = []
    rows = scan.select(["episode_index", "length", "stats"]).to_arrow()
    for row in rows.to_pylist():
        data = row["stats"]
        raw = GenericVariant.from_arrow_struct(data).to_python() if data else {}
        summary = {}
        for key in ("observation.state", "action"):
            values = (raw or {}).get(key) or {}
            if any(values.get(k) is None for k in metrics):
                raise ValueError(f"Missing {key} statistics in Episode {row['episode_index']}")
            summary[key] = {k: np.atleast_1d(values[k]) for k in metrics}
            if summary[key]["count"].item() != row["length"]:
                raise ValueError(f"Incomplete {key} statistics in Episode {row['episode_index']}")
        summaries.append(summary)
    return aggregate_stats(summaries)


# Hold out Episode 1. Pass episodes=train_ids and tag_name=tag to the training Dataset.
train_ids, tag = [2, 0], "s1"
stats = training_stats(conn, "robot_data", tag, train_ids)
preprocess, postprocess = make_act_pre_post_processors(cfg, stats)
```

The scan rejects duplicate or missing Episode IDs. With `episodes=[2, 0]`,
the Dataset retains that list but reads frames in storage order. LeRobot weights the
summaries by frame count, so a four-frame Episode contributes twice as much
as a two-frame Episode. This counts each action once, even when action windows
overlap or include padding. Save the fitted statistics and reuse the same
processors for evaluation. For exact quantiles, compute them from the original
training frames.
