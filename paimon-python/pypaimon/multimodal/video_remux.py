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

"""Copy video packets into MP4 clips without re-encoding."""

import io
import logging
from bisect import bisect_left
from fractions import Fraction
from itertools import chain
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlparse

from pypaimon.common.uri_reader import FileUriReader


_REMUX_INPUT_BUFFER_BYTES = 1024 * 1024
_REMUX_SOURCE_CACHE_BYTES = 64 * 1024 * 1024
_LOGGER = logging.getLogger(__name__)


class _BoundedBuffer(io.BytesIO):
    def __init__(self, limit):
        super().__init__()
        self.limit = limit

    def write(self, data):
        if self.tell() + len(data) > self.limit:
            raise ValueError("Remuxed video exceeds the memory limit.")
        return super().write(data)


def _require_remux_av():
    import av
    from packaging.version import Version

    if Version(av.__version__) < Version("14.2"):
        raise ImportError("Episode video remux requires PyAV 14.2 or newer.")
    return av


def remux_video_interval(source, start, end, max_bytes=64 * 1024 * 1024, *,
                         required_timestamps=()):
    """Return MP4 bytes and (source timestamp, output ordinal) pairs.

    The half-open interval is in seconds. Preserve a preceding keyframe.
    At the next keyframe after the required frames, all their packets may
    already be present in decode order. Otherwise retain the following GOP.
    Decode the resulting clip to verify its presentation timestamps.
    The mapping includes dependency frames; callers select resolved source PTS.
    source is a path or seekable binary stream, owned by the caller.
    """
    av = _require_remux_av()

    start = Fraction(str(start))
    end = Fraction(str(end))
    if start < 0 or end <= start or max_bytes <= 0:
        raise ValueError("Invalid video interval or memory limit.")
    output = _BoundedBuffer(max_bytes)
    mapping = _remux_to(source, start, end, output, required_timestamps, av, max_packets=65536)
    return output.getvalue(), mapping


def _remux_to(source, start, end, output, required_timestamps, av, *,
              max_packets=None, start_at_sample=False):
    selected = []
    seen_pts = set()
    required = set(required_timestamps)
    last_required = max(required, default=None)
    # FileIO streams can issue one remote range request per AVIO read.
    with av.open(source, buffer_size=_REMUX_INPUT_BUFFER_BYTES) as container:
        if not container.streams.video:
            raise ValueError("Source has no video stream.")
        stream = container.streams.video[0]
        if stream.time_base is None:
            raise ValueError("Video has no time base.")
        if start_at_sample:
            # The matched PTS came from a float index. Recover the exact tick
            # so rounding cannot put the seek just before its own keyframe.
            start = round(start / stream.time_base) * stream.time_base
        seek_time = start
        backoff = Fraction(1)
        while True:
            container.seek(int(seek_time / stream.time_base), stream=stream,
                           backward=True, any_frame=False)
            packets = container.demux(stream)
            first = next((p for p in packets if p.size), None)
            if first is None or first.pts is None:
                raise ValueError("Cannot find a preceding keyframe.")
            first_time = first.pts * (first.time_base or stream.time_base)
            if first.is_keyframe and first_time <= start:
                break
            # Some demuxers seek by DTS; with B-frames this may land after
            # the requested presentation time. Retry an earlier seek point.
            if seek_time == 0:
                raise ValueError("Cannot find a preceding keyframe.")
            seek_time = max(Fraction(0), start - backoff)
            backoff *= 2
        with av.open(output, mode="w", format="mp4") as muxer:
            target = muxer.add_stream_from_template(stream, opaque=True)
            started = False
            origin = None
            following_gops = 0
            for packet in chain([first], packets):
                if not packet.size:
                    continue
                if packet.pts is None or packet.dts is None or packet.is_discard:
                    raise ValueError("Video packet has ambiguous timestamps.")
                timestamp = packet.pts * (packet.time_base or stream.time_base)
                if not started:
                    if not packet.is_keyframe or timestamp > start:
                        raise ValueError("Cannot find a preceding keyframe.")
                    started = True
                    origin = timestamp
                if packet.is_keyframe:
                    # Open GOPs can contain later packets with earlier PTS.
                    # Stop at this keyframe only when every required sample
                    # has already been included in decode order.
                    if (last_required is not None and float(timestamp) > last_required
                            and required.issubset(map(float, seen_pts))):
                        break
                    if timestamp >= end:
                        if following_gops:
                            break
                        following_gops += 1
                if timestamp in seen_pts:
                    raise ValueError("Video has duplicate presentation timestamps.")
                if max_packets is not None and len(selected) >= max_packets:
                    raise ValueError("Remuxed video exceeds the frame limit.")
                seen_pts.add(timestamp)
                selected.append(timestamp)
                shift = origin / (packet.time_base or stream.time_base)
                if shift.denominator != 1:
                    raise ValueError("Cannot normalize packet time base.")
                packet.pts -= int(shift)
                packet.dts -= int(shift)
                packet.stream = target
                muxer.mux(packet)
    # Leading B-frames of an open GOP may precede its keyframe in
    # presentation order. They are outside the requested interval and the
    # normalized MP4 discards them; do not assign output ordinals to them.
    expected = sorted(timestamp for timestamp in selected if timestamp >= origin)
    actual = []
    output.seek(0)
    with av.open(output) as container:
        for frame in container.decode(video=0):
            if frame.pts is None:
                raise ValueError("Remuxed frame has no presentation timestamp.")
            actual.append(frame.pts * frame.time_base + origin)
            if len(actual) > len(expected):
                raise ValueError("Remux changed the number of frames.")
    if actual != expected:
        raise ValueError("Remux changed presentation timestamps or frame count.")
    mapping = [(timestamp, ordinal) for ordinal, timestamp in enumerate(actual)]
    if not mapping:
        raise ValueError("Requested interval contains no video frames.")
    return mapping


class _EpisodeVideoSources(dict):
    """Serve remuxed clips and cache remote source blocks."""

    def __init__(self, delegate, remux_file_keys=None, task_intervals=None):
        super().__init__()
        self.delegate = delegate
        self._remux_file_keys = remux_file_keys
        self._task_intervals = task_intervals or {}
        self._temporary = None
        self._task_clips = {}
        self._whole_copies = set()
        self._staged_files = {}
        self._source_cache = None
        self.payloads = {}
        self.clips = {}
        self.sequence = 0

    def create(self, uri):
        return self if uri.startswith("paimon-remux:") else self.delegate.create(uri)

    def new_input_stream(self, uri):
        if uri in self._staged_files:
            return self._staged_files[uri].open("rb")
        return io.BytesIO(self.payloads[uri])

    def next_episode(self, episode_index=None):
        self.clips.clear()
        self.payloads.clear()
        for key, clip in list(self._task_clips.items()):
            if episode_index is not None and episode_index > self._task_intervals[key][2]:
                self._staged_files.pop(clip[0]).unlink()
                del self._task_clips[key]

    def close(self):
        if self._temporary is not None:
            self._temporary.cleanup()

    def remuxes(self, source_key):
        return self._remux_file_keys is None or (
            source_key in self._remux_file_keys and source_key not in self._whole_copies)

    def _open_source(self, uri, source_length):
        reader = self.delegate.create(uri)
        if (source_length and isinstance(reader, FileUriReader)
                and urlparse(uri).scheme not in ("", "file")):
            # Each clip gets its own cursor; adjacent clips can reuse MP4
            # headers and overlapping GOP data from the same source URI.
            from pypaimon.execution.python.filesystem.caching_file_io import CachingInputStream, LocalMemoryCacheManager
            if self._source_cache is None:
                self._source_cache = LocalMemoryCacheManager(_REMUX_SOURCE_CACHE_BYTES, _REMUX_INPUT_BUFFER_BYTES)
            return CachingInputStream(reader.file_io, uri, self._source_cache, file_size=source_length)
        return reader.new_input_stream(uri)

    @staticmethod
    def _clip(name, length, mapping):
        return (name, length, [float(t) for t, unused in mapping],
                [ordinal for unused, ordinal in mapping])

    def _stage_task_clip(self, source_key, uri, source_length, required_timestamps):
        start, end, _ = self._task_intervals[source_key]
        samples = required_timestamps(start, end)
        if not samples:
            return None
        if self._temporary is None:
            self._temporary = TemporaryDirectory(prefix="paimon-lerobot-")
        name = "paimon-remux:task-%d" % self.sequence
        self.sequence += 1
        path = Path(self._temporary.name) / ("%d.mp4" % self.sequence)
        av = _require_remux_av()
        with path.open("w+b") as output, self._open_source(uri, source_length) as source:
            try:
                mapping = _remux_to(source, Fraction(samples[0]), Fraction(str(end)), output,
                                    samples, av, start_at_sample=True)
            except (ValueError, av.FFmpegError) as error:
                if isinstance(error, (OSError, MemoryError)):
                    raise
                _LOGGER.debug("Cannot remux shared video %s: %s", source_key, error)
                mapping = []
        clip = self._clip(name, path.stat().st_size, mapping)
        if not set(samples).issubset(clip[2]):
            path.unlink()
            return None
        self._staged_files[name] = path
        self._task_clips[source_key] = clip
        return clip

    def descriptors(self, uri, start, end, timestamps, *, source_length=None,
                    required_timestamps=(), task_key=None, task_timestamps=None, file_io=None):
        """Return clip descriptors, or None when a task should copy the source."""
        import pyarrow as pa
        from pypaimon.multimodal.blob_read import blob_codec

        if self._remux_file_keys is not None:
            clip = self._task_clips.get(task_key)
            if clip is None:
                clip = self._stage_task_clip(task_key, uri, source_length, task_timestamps)
                if clip is None:
                    self._whole_copies.add(task_key)
                    return None
        else:
            key = (uri, start, end)
            clip = self.clips.get(key)
            if clip is None:
                with self._open_source(uri, source_length) as source:
                    payload, mapping = remux_video_interval(
                        source, start, end, required_timestamps=required_timestamps)
                name = "paimon-remux:episode-%d" % self.sequence
                self.sequence += 1
                self.payloads[name] = payload
                clip = self._clip(name, len(payload), mapping)
                self.clips[key] = clip
        name, length, times, ordinals = clip
        result = []
        for timestamp in timestamps:
            # Source timestamps have already been validated by the importer.
            position = bisect_left(times, timestamp)
            candidates = [i for i in (position - 1, position)
                          if 0 <= i < len(times) and abs(times[i] - timestamp) < 1e-7]
            if len(candidates) != 1:
                raise ValueError("Remux cannot map source timestamp %r in [%r, %r); clip range %r."
                                 % (timestamp, start, end, (times[:1], times[-1:])))
            result.append(ordinals[candidates[0]])
        return blob_codec(file_io).video_frame_descriptors(name, 0, length, pa.array(result, type=pa.int64()))
