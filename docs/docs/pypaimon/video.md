---
title: "Video Frames"
description: "Store complete encoded videos and read their logical frame rows for training."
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

# Video Frames

Store encoded videos in `.video` and read individual frames for training.

## Import a Video

With Python 3.10 or newer, install `pypaimon[video]`:

```shell
pip install 'pypaimon[video]'
```

```python
import pyarrow as pa
import pypaimon.multimodal as pm

conn = pm.connect(options={"warehouse": "file:///tmp/video_lake"})
frames = conn.create_table(
    "auto_frames",
    schema=pa.schema([
        pa.field("frame_index", pa.int64()),
        pa.field("timestamp", pa.float64()),
        pa.field("episode_id", pa.int64()),
        pa.field("video", pa.large_binary()),
    ]),
    options={"video-frame-field": "video"},
)
frames.add_video("/data/example.mp4")
frames.add_video("oss://source-bucket/episode-42.mp4", metadata={"episode_id": 42})
# Raw H.264 / H.265: explicitly supply a fixed frame rate.
frames.add_video("oss://source-bucket/episode-42.h265", source_fps=30)
frames.add_video("oss://source-bucket/episode-43.h264", source_fps=30)
```

Generates zero-based `frame_index` and `timestamp` in seconds from the first
frame. `metadata` supplies per-video constants. Containerized videos retain
original bytes and variable frame timing; require one decodable video stream
with strictly increasing PTS.

Set `source_fps` only for raw H.264/H.265 to generate fixed-rate timestamps.
PyPaimon remuxes raw H.264/H.265 streams to a temporary MP4 without re-encoding
to build `moov`. Some frame rates also require a temporary local copy of the
input.

Configure remote credentials on the connection and keep the source unchanged
during import. To supply frame metadata yourself, pass `frames` as shown below.

## Video Frame Storage

For a frame table, set `video-frame-field` to one or more comma-separated
scalar BLOB columns. Paimon stores frame ordinals in `VideoFrameDescriptor`
and compact `.video` indexes, so the normal data file does not need a
`frame_index` or `frame_timestamp` column:

```python
import pyarrow as pa
import pypaimon.multimodal as pm

frames = conn.create_table(
    "video_frames",
    schema=pa.schema([
        pa.field("episode_id", pa.int64()),
        pa.field("state", pa.list_(pa.float32())),
        pa.field("action", pa.list_(pa.float32())),
        pa.field("video", pa.large_binary()),
    ]),
    options={
        "video-frame-field": "video",
    },
)
```

`add_video` accepts a complete encoded-video source plus the ordinary columns
for its logical frame rows. `Blob.from_local` is descriptor-backed and streams
the source; the MP4 is not first loaded into Python memory:

```python
video = pm.Blob.from_local("/data/episode-42.mp4")
frames.add_video(video, frame_rows, first_frame=0)
```

Use `add_videos` to keep one writer and one commit open across several source
videos. This is the path that lets one `.video` object pack multiple complete
MP4 payloads and reduces object/manifest count:

```python
frames.add_videos([
    (pm.Blob.from_local("/data/episode-42.mp4"), episode_42_rows),
    (pm.Blob.from_local("/data/episode-43.mp4"), episode_43_rows),
])
```

To encode an ordered sequence of image bytes or Pillow images before storing
it, use Python 3.10 or newer, install the optional video dependencies, and call
`add_images_as_video`:

```shell
pip install 'pypaimon[video]'
```

```python
frames.add_images_as_video(
    image_frames,
    episode_44_rows,
    fps=30,
    codec="libx264",
    pixel_format="yuv420p",
    gop_size=2,
    codec_options={"crf": "18", "preset": "fast"},
)
```

The image and row counts must match, and every image must have the same
dimensions. The container is MP4; codec-specific options are passed to PyAV.
Encoding may be lossy and the original image payloads are not retained. A
smaller GOP improves random frame access but usually increases file size.
After encoding, Paimon copies the MP4 bytes into `.video` storage without
transcoding them again.

Each item may also be `(video, frame_rows, first_frame)`. Frame ordinals are
generated consecutively from `first_frame`. If application semantics require
PTS, wall-clock time, or a non-unit sampling map, retain that value in a normal
column; `.video` version 1 addresses presentation-order frames with stride one.

Remote sources can use an explicit descriptor. Its URI must be readable with
the table's configured `FileIO` credentials:

```python
video = pm.BlobDescriptor(
    "oss://source-bucket/episode-43.mp4",
    offset=0,
    length=video_size,
)
frames.add_video(video, episode_43_rows)
```

Readers derive frame locations from ordinary MP4 sample tables and cache them per
video in each process. Unsupported containers use the decoder's scan path.
The writer records moov locations while copying video bytes; no separate keyframe
index is generated.

The writer deduplicates exact payload descriptor identity inside each `.video`
file. Its video grouping policy coordinates normal, BLOB, and vector rolling
at payload boundaries. A file may exceed its target before the next boundary.
The normal `.blob` format is unchanged.

### Add a Video Column

Use `__VIDEO_FRAME_FIELD` to add and automatically register a nullable video
column. Existing rows read NULL in the new column:

```python
from pypaimon.schema.data_types import AtomicType
from pypaimon.schema.schema_change import SchemaChange

conn.catalog.alter_table("default.images", [
    SchemaChange.add_column("image_video", AtomicType("BYTES"), "__VIDEO_FRAME_FIELD"),
])
images = conn.get_table("images")
```

Existing video fields are preserved automatically.

### Update frame rows and replace a video

Frame rows use the ordinary table update API for non-video columns. This writes
only the changed data-evolution columns and keeps the existing `.video` object
and frame descriptors unchanged:

```python
frames.update(
    where="episode_id = 42",
    values={"state": corrected_states},
)
```

Writing a complete encoded video uses the specialized API. `replace_video`
selects the matching logical rows in `_ROW_ID` order, assigns consecutive frame
ordinals, and writes a video-column delta without rewriting the normal data
file:

```python
frames.replace_video(
    where="episode_id = 42",
    video=pm.Blob.from_local("/data/episode-42-corrected.mp4"),
    first_frame=0,
)
```

The generic `update()` API rejects assignments to the configured
`video-frame-field`; use `replace_video()` so Paimon can preserve the complete
video payload and its embedded row-to-frame mapping.

### Decode frames from a video clip

Install `pypaimon[video]` to read MP4 frames through the table's FileIO.
`VideoClip.iter_frames()` yields PyAV `VideoFrame` objects in presentation
order. Frames retain their source timestamps and time base. No temporary
object, signed URL, or PyTorch installation is required.

```python
store = table.videos(column="content", key_column="id")
with store.get_object(key="video_001", range="frames=49-58") as clip:
    for frame in clip.iter_frames():
        print(frame.pts, frame.time_base)

    # Clip-relative indices 0, 5 and 9 select source frames 49, 54 and 58.
    for frame in clip.iter_frames(indices=[0, 5, 9]):
        rgb = frame.to_ndarray(format="rgb24")
```

Indices start at zero within the clip. The iterator preserves request order
and repetitions. Negative or out-of-range indices raise `IndexError` when
consumed. For efficient sequential access, use ascending indices. Each call
creates a new iterator. Use the clip context manager to close any active
readers when stopping early.

The reader uses the sample table of a non-fragmented MP4 and seeks to a
preceding keyframe. It can decode a clip starting between keyframes, even
when the clip cannot be copied as a standalone MP4. The decoder may read
additional bytes for dependencies, but yields only the requested frames.
If it cannot verify the frame positions, iteration fails. For MPEG-4 Part 2,
a sample can produce no frame. The iterator checks presentation timestamps
from the beginning of the payload up to the requested position, so a late
selection may require decoding most of the payload.

### Create a temporary URL for a video clip

Use `table.videos()` when each key identifies one complete MP4 BLOB.
It uses the same key lookup as `table.blobs()`. Native execution signs
OSS URLs through the table's Rust FileIO. For Python execution, install
`pypaimon[oss]`.

```python
from datetime import timedelta

store = table.videos(column="content", key_column="id")
with store.get_object(key="video_001", range="frames=48-95") as video:
    url = video.to_presigned_url(validity=timedelta(minutes=30))
    # Wait for the consumer to finish reading the URL inside the block.
```

Frame numbers start at zero, follow presentation order and include both
endpoints. The example selects 48 frames. Use `frames=48-` for all remaining
frames or omit `range` for the whole video. Use `table.blobs()` for byte
ranges. A byte range passed to `VideoClip.from_blob` must itself contain a
complete MP4.

For tables with one row per frame, read the column with
`blob-as-descriptor=true` and order the frames by presentation index.

```python
from datetime import timedelta
from pypaimon.multimodal import VideoClip

with VideoClip.from_frames(table, ordered_frames) as clip:
    url = clip.to_presigned_url(timedelta(minutes=15))
    # The consumer must finish reading the URL before leaving this block.
```

`MultimodalTable.video_clip(ordered_frames)` is the equivalent table method.
Both `table.videos()` and `VideoClip.from_blob()` reject frame rows, including
rows with a byte range. To select the underlying MP4 explicitly, pass
`row.descriptor.payload_descriptor` for a frame row returned by `table.blobs()`.
To select frames within a complete MP4 BLOB use
`VideoClip.from_blob(table, blob, start_frame=0, frame_count=120)`.
`clip.plan()` inspects the MP4 index and codec headers without
writing objects or decoding frames. The plan reports the byte offset, byte
length, output frame count and native dimensions.

The reader requires a non-fragmented MP4 with one video track and a readable
sample index. For the full frame range, OSS copies the exact MP4 payload,
preserving variable frame timing and any audio tracks. For a subrange, the
reader uploads a small MP4 header and copies encoded packets with UploadPartCopy.
Subranges require a single constant-rate video track, no other tracks, and
contiguous samples. The first sample must allow independent decoding.

| MP4 video codec | Requirements for a subrange |
| --- | --- |
| AVC or HEVC | Start at an IDR frame. |
| AV1 (`av01`) | Start with an in-band sequence header followed by a displayed key frame in the same sample. Only single-layer video without a `ctts` box is supported. |
| MPEG-4 Part 2 (`mp4v`) | Use a single Simple Object Type video object layer in the decoder configuration, without composition offsets. Start at a coded I-VOP, optionally preceded by a group header. |

For MPEG-4 Part 2, an uncoded VOP occupies a sample but produces no decoded
frame. Even one before the requested range would shift the frame numbers.
The planner checks up to 32 bytes per sample through the last requested frame
and rejects uncoded VOPs in that prefix.

AV1 samples can contain hidden reference pictures displayed later. Prefer
ending at EOF or immediately before another independent sync sample. The
planner verifies that next sync sample without copying it. For a cut inside
a group of pictures (GOP), each selected sample in the final GOP must contain
exactly one newly decoded, displayed picture. Otherwise the planner rejects
the cut to avoid sharing pictures beyond the requested end.

The planner accepts identical AV1 sequence headers repeated before a frame.
It checks for a single operating point and layer and limits each sequence
header payload to 4 KiB. The `av1C` configuration may contain only one sequence
header, which must come first. The planner initially requests up to 64 bytes
per inspected sample. It parses the available bytes before requesting any
missing header fields and skips intervening metadata payloads.

Both codecs group nearby headers in batches of 128. The planner honors the
FileIO gap, block size and concurrency limits. To limit extra reads, it spends
at most 2 KiB per header on average and one coalescing block in total on gaps.
Large or sparse samples can still require separate range reads. Local cache
reads run serially within a plan to avoid fetching the same cold block
concurrently. Direct OSS reads can run in parallel.

A cut that would add or omit frames raises `VideoClipError`. No re-encoding
or automatic resizing occurs.

Each URL points to a private `_tmp_bloburl_*` object with content type
`video/mp4`. By default, FileIO places it beside the source.
Use `staging_prefix="oss://my-bucket/tmp/video/"` to choose another private
same-region prefix. Credentials must allow source reads, target writes, reads
and deletion. The signed URL uses `fs.oss.endpoint` by default. If the
consumer needs a different address, pass a same-region OSS hostname or
HTTPS endpoint, for example
`clip.to_presigned_url(endpoint="https://oss-cn-hangzhou.aliyuncs.com")`.
This overrides only the download URL for that call. FileIO continues to
use its configured endpoint for copying, verification and cleanup.

Context exit or `clip.close()` attempts to delete each temporary copy using
current credentials. If multipart completion times out, the reader checks
the destination's upload marker before deleting it. If ownership cannot be
verified, the reader leaves the object in place. Versioned destinations
require `oss:DeleteObjectVersion` on the staging prefix for cleanup.
URL expiration alone does not remove objects. Configure a lifecycle rule
for abandoned copies, including noncurrent versions when applicable.
Do not log or persist signed URLs.

### Read with PyTorch DataLoader

Install the PyTorch extra, then convert the multimodal scan directly. Unlike a
regular BLOB materialization, `ScanQuery.to_torch` always returns serialized
descriptors for BLOB columns. DataLoader workers receive Paimon splits and open
the selected video ranges themselves:

```shell
pip install 'pypaimon[torch]'
```

```python
from torch.utils.data import DataLoader

dataset = (
    frames.scan()
    .select(["episode_id", "state", "action", "video"])
    .to_torch(streaming=True)
)

loader = DataLoader(
    dataset,
    batch_size=32,
    num_workers=4,
    shuffle=False,
)
```

The `video` value is serialized `VideoFrameDescriptor` bytes, not repeated MP4
bytes. `VideoFrameCollator` owns a bounded, process-local LRU cache keyed by the
physical video range, so different frame descriptors reuse one decoder session
in each DataLoader worker. `decoder_factory(stream)` opens any codec library;
`decode_fn(decoder, frame_index, row)` receives the embedded frame ordinal.

Set `read.video.max-cached-files` on the table to reuse Arrow S3/OSS input
handles across MP4 payloads in a `.video` file (per collator, default: 0).
Collators in one process can share parsed MP4 indexes when they use the same
FileIO and `metadata_cache` instance with a cache-aware decoder. The sequential
decoder below opens its own MP4 container.

For the built-in indexed reader, pass one cache to LeRobot datasets using the
same table/FileIO. This also applies to `PaimonDatasetReader` and its temporal
windows through `video_metadata_cache`:

```python
import pypaimon.multimodal as pm

cache = pm.VideoMetadataCache()
first = pm.PaimonLeRobotDataset(table, video_backend="pyav", video_metadata_cache=cache)
second = pm.PaimonLeRobotDataset(table, video_backend="pyav", video_metadata_cache=cache)
try:
    a = first[0]
    b = second[0]  # Reuses the first reader's parsed MP4 index.
finally:
    first.close()
    second.close()
```

Caches are process-local. Create shared caches inside each worker; using a cache
inherited through fork raises an error, including through an inherited collator.
Create the collators and their shared cache inside the worker.

```python
import av
import torch
import pypaimon.multimodal as pm
from torch.utils.data import DataLoader


class SequentialPyAvDecoder:
    def __init__(self, stream):
        self.container = av.open(stream)
        self._reset()

    def _reset(self):
        self.frames = iter(self.container.decode(video=0))
        self.next_index = 0

    def frame(self, index):
        if index < self.next_index:
            self.container.seek(0)
            self._reset()
        while self.next_index <= index:
            frame = next(self.frames)
            self.next_index += 1
        array = frame.to_ndarray(format="rgb24")
        return torch.from_numpy(array).permute(2, 0, 1)

    def close(self):
        self.container.close()


def decode_frame(decoder, frame_index, row):
    return decoder.frame(frame_index)


collator = pm.VideoFrameCollator(
    frames,
    video_column="video",
    decoder_factory=SequentialPyAvDecoder,
    decode_fn=decode_frame,
    output_column="frame",
    max_open_videos=4,
    decode_parallelism=4,
)

loader = DataLoader(
    dataset,
    batch_size=32,
    num_workers=4,
    shuffle=False,
    collate_fn=collator,
    persistent_workers=True,
)

for batch in loader:
    # batch["frame"] is [N, C, H, W].
    train(batch["frame"], batch["episode_id"])
```

The example decoder additionally requires `pip install av`; PyAV is not a
PyPaimon dependency.

Define the decoder class and function at module scope when DataLoader uses the
`spawn` multiprocessing method. For sequential video decoding, keep
`shuffle=False`; row-buffer shuffle can turn monotonic frame access into seeks
and require more open decoder sessions. Paimon's worker sharding is split-level,
so it does not duplicate a split across workers.

### Read video training windows

`ContiguousWindowDataset` decodes `video-frame-field` columns directly. It
keeps descriptors through row selection, groups overlapping requests by
physical video, and decodes each selected row once before assembling windows:

```python
video_windows = frames.scan().to_contiguous_window_dataset(
    columns=["state", "video", "action"],
    frame_offsets={"video": [-2, -1, 0], "action": list(range(16))},
    group_key="episode_id",
    order_key="frame_index",
    boundary="pad",
    column_transforms={"video": torch.stack},
    video_backend="pyav",
)

loader = DataLoader(video_windows, batch_size=32, num_workers=4)
for batch in loader:
    # video is [N, T, C, H, W].
    train(batch["video"], batch["state"], batch["action"])
```

Install `pypaimon[torch,video]` for the PyAV path, or install TorchCodec
separately. Omit `video_backend` to select an available decoder. The decoder
and range cache stay local to each DataLoader worker.

Set `decode_parallelism` to decode distinct videos concurrently within a batch.
It defaults to `1`; callbacks sharing mutable state must be thread-safe before
increasing it. Concurrency is capped by `max_open_videos`, and input row order
is preserved. Decoder creation remains sequential.
