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

"""Helpers for descriptor-backed video frame rows."""

import io
import os
import sys
import weakref
from collections import OrderedDict, deque
from collections.abc import Mapping
from concurrent.futures import Future, ThreadPoolExecutor, wait
from contextlib import ExitStack, contextmanager
from fractions import Fraction
from itertools import chain
from threading import RLock

try:
    from contextvars import copy_context
except ImportError:  # Python 3.6
    copy_context = None

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.uri_reader import FileUriReader
from pypaimon.table.row.blob import Blob, OffsetInputStream, VideoFrameDescriptor


_TORCH_AUTOCAST_DEVICE_TYPES = ("cpu", "cuda", "xpu", "ipu", "hpu", "xla", "mps")


def _torch_autocast_value(torch, device_type, generic_name, legacy_name=None):
    generic = getattr(torch, generic_name, None)
    if generic is not None:
        try:
            return generic(device_type)
        except TypeError:
            # Torch 2.3's APIs do not accept a device_type argument.
            pass
        except RuntimeError:
            return None

    module = getattr(torch, device_type, None)
    owners = ((torch, module) if legacy_name is not None else (module,))
    accessor_name = legacy_name or generic_name
    for owner in owners:
        accessor = getattr(owner, accessor_name, None) if owner is not None else None
        if accessor is not None:
            try:
                return accessor()
            except RuntimeError:
                return None
    return None


def _capture_torch_thread_context(torch):
    # get_default_device() ignores the thread-local ``with torch.device(...)`` context.
    default_device = torch.empty(0).device
    device_types = list(_TORCH_AUTOCAST_DEVICE_TYPES)
    if default_device.type not in device_types:
        device_types.append(default_device.type)

    legacy_names = {
        "cpu": ("is_autocast_cpu_enabled", "get_autocast_cpu_dtype"),
        "cuda": ("is_autocast_enabled", "get_autocast_gpu_dtype"),
        "xpu": ("is_autocast_xpu_enabled", "get_autocast_xpu_dtype"),
        "ipu": ("is_autocast_ipu_enabled", "get_autocast_ipu_dtype"),
        "hpu": ("is_autocast_hpu_enabled", "get_autocast_hpu_dtype"),
        "xla": ("is_autocast_xla_enabled", "get_autocast_xla_dtype"),
    }
    autocast = []
    for device_type in device_types:
        enabled_name, dtype_name = legacy_names.get(device_type, (None, None))
        enabled = _torch_autocast_value(
            torch, device_type, "is_autocast_enabled", enabled_name)
        if enabled:
            dtype = _torch_autocast_value(
                torch, device_type, "get_autocast_dtype", dtype_name)
            if dtype is None:
                raise RuntimeError(
                    "Cannot capture the Torch autocast dtype for %s." % device_type)
            autocast.append((device_type, dtype))

    cache_enabled = torch.is_autocast_cache_enabled() if autocast else None
    return (default_device, torch.is_grad_enabled(),
            torch.is_inference_mode_enabled(), cache_enabled, autocast)


@contextmanager
def _restore_torch_thread_context(torch, state):
    default_device, grad_enabled, inference_enabled, cache_enabled, autocast = state
    with ExitStack() as stack:
        device_context = torch.device(default_device)
        # Torch 1.13's device is a value type, not a context manager. It has
        # no thread-local default-device context to restore in a worker.
        if (hasattr(type(device_context), "__enter__")
                and hasattr(type(device_context), "__exit__")):
            stack.enter_context(device_context)
        for device_type, dtype in autocast:
            stack.enter_context(torch.autocast(
                device_type, dtype=dtype, cache_enabled=cache_enabled))
        stack.enter_context(torch.inference_mode(inference_enabled))
        stack.enter_context(torch.set_grad_enabled(grad_enabled))
        yield


def _require_video_av():
    """Check the optional decoder before opening a video source."""
    try:
        import av
    except ImportError as error:
        raise ImportError(
            "Automatic video import requires PyAV; install pypaimon[video]."
        ) from error
    return av


def _raw_video_time_base(fps):
    from numbers import Real

    if isinstance(fps, bool) or not isinstance(fps, Real):
        raise ValueError("source_fps must be a positive finite number.")
    try:
        rate = Fraction(str(fps))
        if rate <= 0 or max(rate.numerator, rate.denominator) > 2147483647:
            raise ValueError()
    except (ValueError, OverflowError):
        raise ValueError("source_fps must be a positive finite representable frame rate.")
    return 1 / rate


_MP4_TOP_LEVEL_BOXES = (
    b"ftyp", b"moov", b"mdat", b"free", b"skip",
    b"wide", b"styp", b"meta", b"pdin", b"uuid",
)
_CONTAINER_VIDEO_EXTENSIONS = frozenset({
    ".mp4", ".m4v", ".mov", ".mkv", ".webm", ".avi", ".ts", ".flv",
})
_RAW_VIDEO_FORMATS = ("h264", "hevc")
_VIDEO_TIMESTAMP_UNIT_SCALES = {
    "ns": 1000000000,
    "us": 1000000,
    "ms": 1000,
}


class _PrefixedStream:
    """Prepend already-peeked header bytes to an underlying binary stream."""

    def __init__(self, prefix, stream):
        self._prefix = bytes(prefix)
        self._offset = 0
        self._stream = stream

    def read(self, size=-1):
        if self._offset >= len(self._prefix):
            return self._stream.read(size)
        if size is None or size < 0:
            head = self._prefix[self._offset:]
            self._offset = len(self._prefix)
            return head + self._stream.read()
        available = len(self._prefix) - self._offset
        if size <= available:
            chunk = self._prefix[self._offset:self._offset + size]
            self._offset += size
            return chunk
        head = self._prefix[self._offset:]
        self._offset = len(self._prefix)
        return head + self._stream.read(size - available)


def _should_probe_raw_video(uri):
    """Avoid extra I/O for known containerized video extensions such as .mp4."""
    from urllib.parse import urlparse

    if not uri:
        return False
    path = urlparse(uri).path
    ext = os.path.splitext(path)[1].lower()
    return ext not in _CONTAINER_VIDEO_EXTENSIONS


def _is_raw_annexb_prefix(head):
    """Return True if leading bytes look like a raw Annex-B H.264/H.265 stream."""
    if not head or len(head) < 4:
        return False
    if len(head) >= 8 and bytes(head[4:8]) in _MP4_TOP_LEVEL_BOXES:
        return False
    idx = 0
    limit = min(len(head), 64)
    while idx < limit and head[idx] == 0:
        idx += 1
    return idx >= 2 and idx + 1 < len(head) and head[idx] == 1


def _normalize_relative_timestamps_seconds(timestamps, *, unit="ns"):
    """Validate strictly increasing timestamps and convert to relative seconds.

    Uses NumPy arrays and subtracts the origin before scaling to float64
    seconds so 64-bit nanosecond epoch timestamps preserve full precision.
    """
    from numbers import Real
    import numpy as np

    normalized_unit = str(unit).strip().lower() if unit is not None else ""
    if normalized_unit not in _VIDEO_TIMESTAMP_UNIT_SCALES:
        raise ValueError(
            "Timestamp unit must be one of 'ns', 'us', 'ms' "
            "(seconds 's' is not supported), got %r." % (unit,)
        )

    if isinstance(timestamps, np.ndarray):
        arr = timestamps
        if arr.ndim != 1 or arr.size == 0:
            raise ValueError("Video frame timestamps must not be empty.")
        if arr.dtype == np.bool_ or not (
            np.issubdtype(arr.dtype, np.integer)
            or np.issubdtype(arr.dtype, np.floating)
        ):
            raise ValueError(
                "Invalid frame timestamp array dtype: %r." % (arr.dtype,)
            )
    else:
        raw_list = list(timestamps)
        if not raw_list:
            raise ValueError("Video frame timestamps must not be empty.")
        for index, raw in enumerate(raw_list):
            if raw is None or isinstance(raw, bool) or not isinstance(raw, Real):
                raise ValueError(
                    "Invalid frame timestamp at index %d: %r." % (index, raw)
                )
        arr = np.asarray(raw_list)

    if np.issubdtype(arr.dtype, np.floating):
        non_finite = np.flatnonzero(~np.isfinite(arr))
        if non_finite.size:
            idx = int(non_finite[0])
            raise ValueError(
                "Frame timestamp at index %d must be finite, got %r."
                % (idx, arr[idx].item())
            )

    if arr.size > 1:
        non_inc = np.flatnonzero(arr[1:] <= arr[:-1])
        if non_inc.size:
            idx = int(non_inc[0]) + 1
            raise ValueError(
                "Frame timestamps must be strictly increasing "
                "(frame %d: %r <= frame %d: %r)."
                % (idx, arr[idx].item(), idx - 1, arr[idx - 1].item())
            )

    scale = float(_VIDEO_TIMESTAMP_UNIT_SCALES[normalized_unit])
    if np.issubdtype(arr.dtype, np.integer):
        if arr.dtype.itemsize < 8:
            arr64 = arr.astype(np.int64)
            return (arr64 - arr64[0]).astype(np.float64) / scale
        if arr.dtype == np.int64 and int(arr[0]) < 0 and int(arr[-1]) > 0:
            # Guard against signed int64 overflow when spanning negative to positive.
            if int(arr[-1]) - int(arr[0]) > np.iinfo(np.int64).max:
                return (arr.astype(np.float64) - float(arr[0])) / scale
        return (arr - arr[0]).astype(np.float64) / scale
    return (arr.astype(np.float64) - float(arr[0])) / scale


def _extract_stream_fps(stream, *, allow_fallback=False):
    candidates = []
    codec_ctx = getattr(stream, "codec_context", None)
    if codec_ctx is not None:
        candidates.append(getattr(codec_ctx, "framerate", None))
    if allow_fallback:
        candidates.append(getattr(stream, "guessed_rate", None))
        candidates.append(getattr(stream, "average_rate", None))
    for rate in candidates:
        if rate is not None:
            try:
                frac = Fraction(rate)
                if frac > 0 and max(frac.numerator, frac.denominator) <= 2147483647:
                    return frac
            except (TypeError, ValueError, ZeroDivisionError):
                continue
    return None


def _set_output_stream_time_base(stream, time_base):
    try:
        stream.time_base = time_base
    except RuntimeError:
        # PyAV 14.2 exposes template streams as decoder contexts whose
        # time_base cannot be set before start_encoding().
        pass


def _remux_raw_video(
        source,
        output_path,
        *,
        time_base=None,
        timestamps=None,
        timestamp_unit="ns",
        first_frame=0,
        row_count=None):
    """Remux raw Annex-B H.264/H.265 into MP4 with moov without re-encoding."""
    from array import array
    import shutil
    import tempfile

    av = _require_video_av()
    probe_tb = time_base if time_base is not None else Fraction(1, 1000)

    # Snapshot to disk for both passes.
    with tempfile.TemporaryFile() as raw:
        shutil.copyfileobj(source, raw, length=1024 * 1024)
        raw.seek(0)
        ordinals = array("q")
        frame_count = 0
        delay = 0
        with av.open(raw) as container:
            fmt_name = container.format.name
            if fmt_name not in _RAW_VIDEO_FORMATS or len(container.streams) != 1:
                raise ValueError(
                    "source_fps is only supported for a raw H.264/AVC or raw H.265/HEVC stream."
                )
            stream_fps = _extract_stream_fps(container.streams.video[0], allow_fallback=False)
            fallback_fps = stream_fps or _extract_stream_fps(
                container.streams.video[0], allow_fallback=True
            )
            for packet in container.demux(video=0):
                if packet.size:
                    # Track packet IDs through B-frame reordering.
                    packet.pts = len(ordinals)
                    packet.dts = None
                    packet.time_base = probe_tb
                    ordinals.append(-1)
                for frame in packet.decode():
                    identity = frame.pts
                    if frame.is_corrupt or identity is None or not 0 <= identity < len(ordinals) \
                            or ordinals[identity] != -1:
                        raise ValueError("Cannot determine raw %s frame order." % fmt_name.upper())
                    ordinals[identity] = frame_count
                    delay = max(delay, identity - frame_count)
                    frame_count += 1
        if not frame_count or frame_count != len(ordinals):
            raise ValueError(
                "Raw %s must contain one decodable frame per packet." % fmt_name.upper()
            )

        effective_rows = len(timestamps) if timestamps is not None else row_count
        if effective_rows is not None and first_frame + effective_rows > frame_count:
            raise ValueError(
                "Frame range [%d, %d) is out of bounds for raw %s stream with %d frames."
                % (first_frame, first_frame + effective_rows, fmt_name.upper(), frame_count)
            )

        if timestamps is not None:
            import numpy as np

            expected_fps = (1 / time_base) if time_base is not None else stream_fps
            clean_ts = _normalize_relative_timestamps_seconds(
                timestamps, unit=timestamp_unit
            )

            if clean_ts.size == frame_count and first_frame == 0:
                full_ts = clean_ts
            else:
                if expected_fps is not None:
                    step_sec = 1.0 / float(expected_fps)
                elif clean_ts.size > 1:
                    step_sec = float(np.median(np.diff(clean_ts)))
                else:
                    step_sec = 1.0 / 30.0
                full_ts = np.empty(frame_count, dtype=np.float64)
                if first_frame > 0:
                    full_ts[:first_frame] = (
                        clean_ts[0]
                        - np.arange(first_frame, 0, -1, dtype=np.float64) * step_sec
                    )
                tail_start = first_frame + clean_ts.size
                full_ts[first_frame:tail_start] = clean_ts
                if tail_start < frame_count:
                    full_ts[tail_start:] = (
                        clean_ts[-1]
                        + np.arange(1, frame_count - tail_start + 1, dtype=np.float64) * step_sec
                    )

            out_tb = Fraction(1, 1000000)
            pres_pts = np.rint((full_ts - full_ts[0]) * 1000000.0).astype(np.int64)
            if frame_count > 1:
                bad_pts = np.flatnonzero(pres_pts[1:] <= pres_pts[:-1])
                if bad_pts.size:
                    raise ValueError(
                        "Frame timestamps cannot be represented with strictly "
                        "increasing microsecond precision at frame %d." % (int(bad_pts[0]) + 1)
                    )
                step_ticks = int(pres_pts[1] - pres_pts[0])
            elif expected_fps is not None:
                step_ticks = max(1, int(round(1000000 / float(expected_fps))))
            else:
                step_ticks = 33333
            if delay > 0:
                prefix = np.arange(-delay, 0, dtype=np.int64) * step_ticks
                dts_seq = np.concatenate((prefix, pres_pts[:-delay]))
            else:
                dts_seq = pres_pts
            dts_durations = np.empty(frame_count, dtype=np.int64)
            if frame_count > 1:
                dts_durations[:-1] = np.diff(dts_seq)
            dts_durations[-1] = step_ticks

            raw.seek(0)
            with av.open(raw) as container, av.open(output_path, "w", format="mp4") as output:
                if hasattr(output, "add_stream_from_template"):
                    stream = output.add_stream_from_template(container.streams.video[0], opaque=True)
                else:
                    stream = output.add_stream(template=container.streams.video[0])
                _set_output_stream_time_base(stream, out_tb)
                output.start_encoding()
                count = 0
                for packet in container.demux(video=0):
                    if not packet.size:
                        continue
                    pkt_pts = int(pres_pts[ordinals[count]])
                    pkt_dts = int(dts_seq[count])
                    pkt_dur = int(dts_durations[count])
                    try:
                        packet.duration = pkt_dur
                        packet.pts = pkt_pts
                        packet.dts = pkt_dts
                        packet.time_base = out_tb
                    except AttributeError:
                        # PyAV 12 has read-only packet.duration.
                        duration = packet.duration
                        if duration is not None and duration > 0:
                            exact = (out_tb * pkt_dur) / duration
                            bounded = exact.limit_denominator(2147483647)
                            if bounded <= 0 or bounded.numerator > 2147483647:
                                raise ValueError("Cannot represent raw video timestamps in MP4.")
                            packet.pts = int(round((pkt_pts * out_tb) / bounded))
                            packet.dts = int(round((pkt_dts * out_tb) / bounded))
                            packet.time_base = bounded
                        else:
                            packet.pts = pkt_pts
                            packet.dts = pkt_dts
                            packet.time_base = out_tb
                    packet.stream = stream
                    output.mux(packet)
                    count += 1
                if count != frame_count:
                    raise ValueError(
                        "Raw %s packet count changed during remux." % fmt_name.upper()
                    )
            return frame_count

        effective_tb = time_base
        if effective_tb is None:
            if fallback_fps is not None:
                effective_tb = 1 / fallback_fps
            else:
                raise ValueError(
                    "Cannot determine frame rate for raw %s stream; supply "
                    "source_fps or include a 'timestamp' column in frames."
                    % fmt_name.upper()
                )

        raw.seek(0)
        with av.open(raw) as container, av.open(output_path, "w", format="mp4") as output:
            if hasattr(output, "add_stream_from_template"):
                stream = output.add_stream_from_template(container.streams.video[0], opaque=True)
            else:
                stream = output.add_stream(template=container.streams.video[0])
            _set_output_stream_time_base(stream, effective_tb)
            output.start_encoding()
            ratio = effective_tb / stream.time_base
            if ratio.denominator != 1:
                raise ValueError("MP4 cannot represent source_fps exactly.")
            tick = int(ratio)
            packet_time_bases = {}
            count = 0
            for packet in container.demux(video=0):
                if not packet.size:
                    continue
                # Keep PyAV 12's read-only duration; bound the AVRational denominator.
                duration = packet.duration
                if duration is None or duration <= 0:
                    if fmt_name == "hevc":
                        raise ValueError("Raw HEVC packet has no duration.")
                    try:
                        packet.duration = tick
                    except AttributeError:
                        pass
                    packet.pts = ordinals[count] * tick
                    packet.dts = (count - delay) * tick
                    packet.time_base = stream.time_base
                else:
                    if duration not in packet_time_bases:
                        exact = effective_tb / duration
                        bounded = exact.limit_denominator(2147483647)
                        error = abs(bounded - exact) * duration * (frame_count + delay + 1)
                        # Every PTS/DTS and duration must round to the same MP4 tick.
                        if bounded <= 0 or bounded.numerator > 2147483647 or error >= stream.time_base / 2:
                            raise ValueError("Cannot represent raw %s timestamps exactly in MP4." % fmt_name.upper())
                        packet_time_bases[duration] = bounded
                    packet.pts = ordinals[count] * duration
                    packet.dts = (count - delay) * duration
                    packet.time_base = packet_time_bases[duration]
                packet.stream = stream
                output.mux(packet)
                count += 1
            if count != frame_count:
                raise ValueError("Raw %s packet count changed during remux." % fmt_name.upper())
        return frame_count


def _remux_raw_hevc(source, output_path, time_base):
    """Preserve HEVC/H.264 packets and assign constant-rate presentation timestamps."""
    return _remux_raw_video(source, output_path, time_base=time_base)


def _extract_frame_timestamps(frame_table, options):
    """Extract configured timestamp column and validated unit from an Arrow table."""
    import pyarrow as pa
    import pyarrow.compute as pc

    timestamp_field = options.write_video_timestamp_field()
    configured_unit = options.write_video_timestamp_unit()
    if timestamp_field is None or frame_table is None:
        return None, configured_unit

    if timestamp_field not in frame_table.column_names:
        raise ValueError(
            "Configured %s %r does not exist in frames."
            % (CoreOptions.WRITE_VIDEO_TIMESTAMP_FIELD.key(), timestamp_field)
        )
    col = frame_table[timestamp_field]
    if col.null_count == frame_table.num_rows:
        raise ValueError(
            "Configured %s %r contains only NULL values."
            % (CoreOptions.WRITE_VIDEO_TIMESTAMP_FIELD.key(), timestamp_field)
        )
    if col.null_count > 0:
        first_null = int(pc.index(pc.is_null(col), True).as_py())
        raise ValueError(
            "Invalid frame timestamp at index %d: None." % first_null
        )

    unit_explicit = (
        CoreOptions.WRITE_VIDEO_TIMESTAMP_UNIT.key() in options.options.to_map()
    )
    if pa.types.is_timestamp(col.type):
        arrow_unit = col.type.unit
        if arrow_unit not in _VIDEO_TIMESTAMP_UNIT_SCALES:
            raise ValueError(
                "Arrow timestamp column %r uses unsupported unit %r; "
                "only 'ns', 'us', 'ms' are supported."
                % (timestamp_field, arrow_unit)
            )
        if unit_explicit and configured_unit != arrow_unit:
            raise ValueError(
                "Configured %s %r does not match Arrow column %r unit %r."
                % (
                    CoreOptions.WRITE_VIDEO_TIMESTAMP_UNIT.key(),
                    configured_unit,
                    timestamp_field,
                    arrow_unit,
                )
            )
        timestamps = (
            col.cast(pa.int64()).combine_chunks().to_numpy(zero_copy_only=False)
        )
        return timestamps, arrow_unit
    if pa.types.is_integer(col.type) or pa.types.is_floating(col.type):
        return col.combine_chunks().to_numpy(zero_copy_only=False), configured_unit
    raise ValueError(
        "Configured %s %r must have numeric or timestamp type, got %s."
        % (CoreOptions.WRITE_VIDEO_TIMESTAMP_FIELD.key(), timestamp_field, col.type)
    )


class _RawVideoRemuxSession:
    """Manage temporary MP4 remux outputs for raw H.264/H.265 writes.

    Reuses the active remuxed payload for consecutive slices of the same raw
    source so VideoFormatWriter deduplicates physical payloads, and releases
    the previous temporary MP4 as soon as the writer moves to a different
    source.
    """

    def __init__(self, raw_table):
        self._raw_table = raw_table
        self._active_dir = None
        self._active_source = None
        self._active_remuxed = None
        self._active_frame_count = 0
        self._active_has_timestamps = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False

    def close(self):
        self._release_active()

    def _release_active(self):
        directory = self._active_dir
        self._active_dir = None
        self._active_source = None
        self._active_remuxed = None
        self._active_frame_count = 0
        self._active_has_timestamps = False
        if directory is not None:
            directory.cleanup()

    def prepare(self, payload, frame_table=None, *, first_frame=0, row_count=None):
        """Remux raw H.264/H.265 into MP4 with moov; leave MP4 untouched."""
        import tempfile
        from pypaimon.table.row.blob import BlobDescriptor

        if not _should_probe_raw_video(payload.uri):
            self._release_active()
            return payload

        effective_rows = (
            frame_table.num_rows if frame_table is not None else row_count
        )
        options = self._raw_table.options
        timestamp_field = options.write_video_timestamp_field()

        # Reuse the active remuxed payload for consecutive slices of the same
        # source when no per-slice timestamps alter its timeline.
        if (
            self._active_source == payload
            and not self._active_has_timestamps
            and timestamp_field is None
        ):
            if (
                effective_rows is not None
                and first_frame + effective_rows > self._active_frame_count
            ):
                raise ValueError(
                    "Frame range [%d, %d) is out of bounds for raw video with %d frames."
                    % (first_frame, first_frame + effective_rows, self._active_frame_count)
                )
            return self._active_remuxed

        self._release_active()

        reader = self._raw_table.file_io.uri_reader_factory.create(payload.uri)
        with Blob.from_descriptor(reader, payload).new_input_stream() as stream:
            head = stream.read(64)
            if not _is_raw_annexb_prefix(head):
                return payload
            timestamps, effective_unit = _extract_frame_timestamps(
                frame_table, options
            )
            directory = tempfile.TemporaryDirectory(prefix="paimon_raw_video_")
            try:
                path = os.path.join(directory.name, "video.mp4")
                frame_count = _remux_raw_video(
                    _PrefixedStream(head, stream),
                    path,
                    timestamps=timestamps,
                    timestamp_unit=effective_unit,
                    first_frame=first_frame,
                    row_count=effective_rows,
                )
                remuxed = BlobDescriptor(path, 0, os.path.getsize(path))
            except BaseException:
                directory.cleanup()
                raise
            self._active_dir = directory
            self._active_source = payload
            self._active_remuxed = remuxed
            self._active_frame_count = frame_count
            self._active_has_timestamps = timestamps is not None
            return remuxed


def _inspect_video_frames(source):
    """Read presentation timestamps without retaining decoded images."""
    av = _require_video_av()
    from array import array

    timestamps = array("d")
    first_time = None
    previous_time = None
    with av.open(source) as container:
        if len(container.streams.video) != 1:
            raise ValueError("Automatic video import requires one video stream.")
        for frame in container.decode(container.streams.video[0]):
            if frame.is_corrupt:
                raise ValueError("Video contains a corrupt frame.")
            if frame.pts is None or frame.time_base is None:
                raise ValueError("Video frame is missing a presentation timestamp.")
            current_time = frame.pts * frame.time_base
            if previous_time is not None and current_time <= previous_time:
                raise ValueError("Video presentation timestamps must be strictly increasing.")
            if first_time is None:
                first_time = current_time
            timestamps.append(float(current_time - first_time))
            previous_time = current_time
    if not timestamps:
        raise ValueError("Video contains no decodable frames.")
    return timestamps


class _VideoDecodePool:
    """One lazily created decode pool per dataset and worker process."""

    def __init__(self):
        self._executor = None
        self._parallelism = 0
        self._pid = os.getpid()

    def get(self, parallelism):
        if self._pid != os.getpid():
            # Never join threads inherited from the parent process.
            self._executor = None
            self._pid = os.getpid()
        if self._executor is not None and self._parallelism != parallelism:
            self.close()
        if parallelism > 1 and self._executor is None:
            self._executor = ThreadPoolExecutor(max_workers=parallelism)
        self._parallelism = parallelism
        return self._executor

    def close(self):
        executor, self._executor = self._executor, None
        if executor is not None and self._pid == os.getpid():
            executor.shutdown(wait=True)

    def __getstate__(self):
        return {"_executor": None, "_parallelism": 0, "_pid": None}


def _encode_images_to_video(
        images,
        output_path,
        *,
        fps,
        codec,
        pixel_format,
        gop_size,
        codec_options=None):
    if isinstance(fps, bool) or not isinstance(fps, int) or fps <= 0:
        raise ValueError("fps must be a positive int.")
    if not isinstance(codec, str) or not codec:
        raise ValueError("codec must be a non-empty string.")
    if not isinstance(pixel_format, str) or not pixel_format:
        raise ValueError("pixel_format must be a non-empty string.")
    if isinstance(gop_size, bool) \
            or not isinstance(gop_size, int) or gop_size <= 0:
        raise ValueError("gop_size must be a positive int.")
    if codec_options is not None and not isinstance(codec_options, Mapping):
        raise ValueError("codec_options must be a mapping or None.")

    try:
        import av
        from PIL import Image
    except ImportError as error:
        raise ImportError(
            "Image-to-video encoding requires PyAV and Pillow; install "
            "pypaimon[video]."
        ) from error

    iterator = iter(images)
    try:
        first = next(iterator)
    except StopIteration as error:
        raise ValueError("images must contain at least one frame.") from error

    def open_image(value):
        if isinstance(value, (bytes, bytearray, memoryview)):
            image = Image.open(io.BytesIO(bytes(value)))
        elif isinstance(value, Image.Image):
            image = value
        else:
            raise TypeError(
                "images must contain encoded image bytes or Pillow images."
            )
        image.load()
        return image.convert("RGB")

    first = open_image(first)
    width, height = first.size
    time_base = Fraction(1, fps)
    count = 0
    try:
        with av.open(output_path, mode="w", format="mp4") as container:
            stream = container.add_stream(
                codec,
                rate=fps,
                options={
                    str(key): str(value)
                    for key, value in (codec_options or {}).items()
                },
            )
            stream.width = width
            stream.height = height
            stream.pix_fmt = pixel_format
            stream.gop_size = gop_size
            stream.time_base = time_base
            decoded = chain(
                (first,), (open_image(value) for value in iterator)
            )
            for count, image in enumerate(decoded, start=1):
                if image.size != (width, height):
                    raise ValueError(
                        "All images must have the same dimensions."
                    )
                frame = av.VideoFrame.from_image(image)
                frame.pts = count - 1
                frame.time_base = time_base
                for packet in stream.encode(frame):
                    container.mux(packet)
            for packet in stream.encode():
                container.mux(packet)
    except BaseException:
        try:
            os.remove(output_path)
        except FileNotFoundError:
            pass
        raise
    return count


class _PrefetchedVideo(io.BytesIO):
    """Buffer a payload while preserving its source metadata and lifetime."""

    def __init__(self, payload, source):
        self._source = source
        super().__init__(payload)
        self.video_prefetch_bytes = len(payload)

    def __getattr__(self, name):
        return getattr(self._source, name)

    def close(self):
        if not self.closed:
            try:
                self._source.close()
            finally:
                super().close()


class VideoMetadataCache:
    """Process-local cache for parsed video metadata.

    Values must support weak references. Strong retention requires ``nbytes``
    and is bounded by bytes and entry count. Create a new cache in each worker;
    operations on an inherited cache fail without touching its objects or locks.
    """

    def __init__(self, max_bytes=16 * 1024 * 1024, max_entries=64):
        self._max_bytes = max_bytes
        self._max_entries = max_entries
        self._values = weakref.WeakValueDictionary()
        self._retained = OrderedDict()
        self._bytes = 0
        self._lock = RLock()
        self._pending = {}
        self._owner_pid = os.getpid()

    def _ensure_process_local(self):
        if self._owner_pid != os.getpid():
            raise RuntimeError("Create a new VideoMetadataCache in the child process.")

    def get(self, key, default=None):
        self._ensure_process_local()
        with self._lock:
            if key in self._retained:
                self._retained.move_to_end(key)
            return self._values.get(key, default)

    def __setitem__(self, key, value):
        self._ensure_process_local()
        with self._lock:
            self._values[key] = value
            previous = self._retained.pop(key, None)
            if previous is not None:
                self._bytes -= previous.nbytes
            size = getattr(value, "nbytes", None)
            if size is None or size > self._max_bytes:
                return
            self._retained[key] = value
            self._bytes += size
            while self._bytes > self._max_bytes or len(self._retained) > self._max_entries:
                _, removed = self._retained.popitem(last=False)
                self._bytes -= removed.nbytes

    def __getitem__(self, key):
        self._ensure_process_local()
        with self._lock:
            value = self._values[key]
            if key in self._retained:
                self._retained.move_to_end(key)
            return value

    def __delitem__(self, key):
        self._ensure_process_local()
        with self._lock:
            del self._values[key]
            previous = self._retained.pop(key, None)
            if previous is not None:
                self._bytes -= previous.nbytes

    def __len__(self):
        self._ensure_process_local()
        with self._lock:
            return len(self._values)

    def get_or_load(self, key, loader):
        """Return a cached value, sharing one in-flight load per key."""
        self._ensure_process_local()
        with self._lock:
            value = self.get(key)
            if value is not None:
                return value
            pending = self._pending.get(key)
            owner = pending is None
            if owner:
                pending = self._pending[key] = Future()
        if not owner:
            return pending.result()
        try:
            value = loader()
            with self._lock:
                self[key] = value
                self._pending.pop(key)
                pending.set_result(value)
            return value
        except BaseException as error:
            with self._lock:
                self._pending.pop(key)
                pending.set_exception(error)
            raise

    def clear(self):
        self._ensure_process_local()
        with self._lock:
            self._retained.clear()
            self._bytes = 0
            self._values.clear()


_VideoMetadataCache = VideoMetadataCache


class _VideoStorageScope:
    """Hash a FileIO by identity and keep it alive while its keys are cached."""

    def __init__(self, file_io):
        self._file_io = file_io

    def __hash__(self):
        return id(self._file_io)

    def __eq__(self, other):
        return isinstance(other, _VideoStorageScope) and self._file_io is other._file_io


class _VideoFileHandle:
    def __init__(self, stream):
        self.stream = stream
        self.leases = weakref.WeakSet()
        self.failed = False


class _VideoFileCursor(io.RawIOBase):
    """An independent cursor on a pooled Arrow input file."""

    def __init__(self, handle):
        super().__init__()
        self._handle = handle
        self._position = 0

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        self._checkClosed()
        return self._position

    def seek(self, offset, whence=io.SEEK_SET):
        self._checkClosed()
        if whence == io.SEEK_CUR:
            offset += self._position
        elif whence == io.SEEK_END:
            offset += self._handle.stream.size()
        elif whence != io.SEEK_SET:
            raise ValueError("Invalid seek origin: %s" % whence)
        if offset < 0:
            raise ValueError("Negative seek position: %s" % offset)
        self._position = offset
        return offset

    def read(self, size=-1):
        self._checkClosed()
        stream = self._handle.stream
        try:
            remaining = max(0, stream.size() - self._position)
            size = remaining if size is None or size < 0 else min(size, remaining)
            data = stream.read_at(size, self._position) if size else b""
        except Exception:
            self._handle.failed = True
            raise
        self._position += len(data)
        return data

    def readinto(self, buffer):
        data = self.read(len(buffer))
        buffer[:len(data)] = data
        return len(data)


class _PooledVideoInputStream(OffsetInputStream):
    def readinto(self, buffer):
        view = memoryview(buffer).cast("B")
        if view.readonly:
            raise TypeError("readinto requires a writable buffer")
        return super().readinto(view)


class _VideoFilePool:
    def __init__(self, capacity):
        self._capacity = capacity
        self._handles = OrderedDict()

    def open(self, file_io, path):
        key = (file_io, path)
        handle = self._handles.get(key)
        if handle is not None and handle.failed:
            if any(not lease.closed for lease in handle.leases):
                return None
            self._handles.pop(key)
            handle.stream.close()
            handle = None
        if handle is None:
            if len(self._handles) >= self._capacity:
                idle = next((item for item, candidate in self._handles.items()
                             if all(lease.closed for lease in candidate.leases)), None)
                if idle is None:
                    return None
                self._handles.pop(idle).stream.close()
            handle = _VideoFileHandle(FileUriReader(file_io).new_input_stream(path))
            self._handles[key] = handle
        self._handles.move_to_end(key)
        cursor = _VideoFileCursor(handle)
        handle.leases.add(cursor)
        return cursor

    def close(self):
        with ExitStack() as close:
            for handle in self._handles.values():
                close.callback(handle.stream.close)
            self._handles.clear()


class VideoFrameCollator:
    """Decode frame rows in a DataLoader worker while reusing video sessions.

    ``decoder_factory`` receives a seekable stream containing exactly one
    descriptor-backed video. ``decode_fn`` receives the cached decoder, the
    frame ordinal embedded in the descriptor, and one row dictionary. This
    keeps Paimon independent of a particular video codec library while allowing
    PyAV, TorchCodec, or an application decoder to be plugged in.

    Batch inputs are grouped by physical video and decoded in ascending frame
    order to avoid unnecessary decoder seeks. Rows are restored to their input
    order before ``collate_fn`` is called.

    ``decode_parallelism`` runs callbacks for distinct videos concurrently,
    bounded by ``max_open_videos``. It defaults to 1 for callbacks that share
    mutable state. Decoder creation stays ordered; callbacks for a single
    video never overlap.

    Optional ``decode_batch_fn`` replaces ``decode_fn`` for each payload group.
    It receives the cached decoder, sorted frame indices, and corresponding row
    dictionaries, and returns a sequence with one frame per row in that order.
    At least one of ``decode_fn`` or ``decode_batch_fn`` must be provided.

    ``prefetch_max_bytes`` opts into whole-payload prefetch for videos fitting
    the remaining encoded-byte budget across cached decoders (default: disabled).
    Larger videos or a full budget retain range reads. The budget is per collator
    and worker; decoder buffers, RGB outputs and temporary copies are additional.

    The cache is process-local and keyed by physical video payload identity.
    The table option ``read.video.max-cached-files`` bounds pooled file handles.
    Share a caller-owned ``metadata_cache`` to reuse parsed indexes across
    collators using the same FileIO in one process.
    ``collate_fn`` defaults to PyTorch's ``default_collate`` and may be replaced
    for decoders that already return batched objects.
    """

    def __init__(
            self,
            table,
            *,
            video_column,
            decoder_factory,
            decode_fn=None,
            output_column="frame",
            max_open_videos=16,
            collate_fn=None,
            decode_batch_fn=None,
            range_parallelism=4,
            prefetch_max_bytes=0,
            decode_parallelism=1,
            metadata_cache=None):
        if not video_column:
            raise ValueError("video_column is required.")
        if not callable(decoder_factory):
            raise ValueError("decoder_factory must be callable.")
        if decode_fn is not None and not callable(decode_fn):
            raise ValueError("decode_fn must be callable or None.")
        if decode_batch_fn is not None and not callable(decode_batch_fn):
            raise ValueError("decode_batch_fn must be callable or None.")
        if decode_fn is None and decode_batch_fn is None:
            raise ValueError(
                "At least one of decode_fn or decode_batch_fn is required.")
        if (
            isinstance(max_open_videos, bool)
            or not isinstance(max_open_videos, int)
            or max_open_videos <= 0
        ):
            raise ValueError("max_open_videos must be a positive int.")
        if collate_fn is not None and not callable(collate_fn):
            raise ValueError("collate_fn must be callable or None.")
        if (isinstance(range_parallelism, bool)
                or not isinstance(range_parallelism, int)
                or range_parallelism <= 0):
            raise ValueError("range_parallelism must be a positive int.")

        if (isinstance(prefetch_max_bytes, bool)
                or not isinstance(prefetch_max_bytes, int)
                or prefetch_max_bytes < 0):
            raise ValueError("prefetch_max_bytes must be a non-negative int.")

        if (isinstance(decode_parallelism, bool)
                or not isinstance(decode_parallelism, int)
                or decode_parallelism <= 0):
            raise ValueError("decode_parallelism must be a positive int.")
        if metadata_cache is not None and not isinstance(metadata_cache, VideoMetadataCache):
            raise TypeError("metadata_cache must be a VideoMetadataCache.")

        raw_table = getattr(table, "raw_table", table)
        file_io = getattr(raw_table, "file_io", None)
        if file_io is None:
            raise ValueError("table must provide raw_table.file_io or file_io.")
        options = getattr(raw_table, "options", None)
        self.file_io = file_io
        self.video_column = video_column
        self.decoder_factory = decoder_factory
        self.decode_fn = decode_fn
        self.decode_batch_fn = decode_batch_fn
        self.output_column = output_column
        self.max_open_videos = max_open_videos
        self.collate_fn = collate_fn
        self.range_parallelism = range_parallelism
        self.prefetch_max_bytes = prefetch_max_bytes
        self.decode_parallelism = decode_parallelism
        self._decode_pool = _VideoDecodePool()
        self._decoders = OrderedDict()
        self._max_cached_video_files = (options.read_video_max_cached_files()
                                        if isinstance(options, CoreOptions) else 0)
        self._video_file_pool = None
        self._video_metadata_cache = (metadata_cache if metadata_cache is not None
                                      else VideoMetadataCache())
        self._metadata_cache_owned = metadata_cache is None
        self._owner_pid = os.getpid()

    def __call__(self, rows):
        self._ensure_process_local_cache()
        single_row = isinstance(rows, Mapping)
        input_rows = [rows] if single_row else list(rows)
        decoded_rows = self._decode_rows(input_rows)
        if single_row:
            return decoded_rows[0]
        return self._collate(decoded_rows)

    def close(self):
        self._decode_pool.close()
        resources = list(self._decoders.values())
        self._decoders.clear()
        if self._metadata_cache_owned:
            self._video_metadata_cache = VideoMetadataCache()
        first_error = None
        for resource in resources:
            try:
                self._close_resource(resource)
            except Exception as error:
                if first_error is None:
                    first_error = error
        if self._video_file_pool is not None:
            try:
                self._video_file_pool.close()
            except Exception as error:
                if first_error is None:
                    first_error = error
            finally:
                self._video_file_pool = None
        if first_error is not None:
            raise first_error

    def __getstate__(self):
        # DataLoader spawn workers must never inherit non-picklable decoder or
        # stream state opened in the parent process.
        state = self.__dict__.copy()
        state["_decoders"] = OrderedDict()
        state["_decode_pool"] = _VideoDecodePool()
        state["_video_metadata_cache"] = None
        state["_video_file_pool"] = None
        state["_metadata_cache_owned"] = True
        state["_owner_pid"] = None
        return state

    @contextmanager
    def _map_decoders(self, requests, decode, parallelism, executor=None):
        self._ensure_process_local_cache()
        limit = min(parallelism, self.max_open_videos, len(requests))
        if executor is None:
            yield (decode(self._decoder(*key), value)
                   for key, value in requests.items())
            return
        items = iter(requests.items())
        pending = deque()
        torch = sys.modules.get("torch")
        torch_context = (_capture_torch_thread_context(torch)
                         if torch is not None else None)

        def run_decode(decoder, value):
            if torch is None:
                return decode(decoder, value)
            with _restore_torch_thread_context(torch, torch_context):
                return decode(decoder, value)

        def submit():
            try:
                key, value = next(items)
            except StopIteration:
                return
            # Keep cache mutations ordered; pending decoders remain most recent.
            decoder = self._decoder(*key)
            if copy_context is None:
                pending.append(executor.submit(run_decode, decoder, value))
            else:
                context = copy_context()
                pending.append(executor.submit(context.run, run_decode, decoder, value))

        def results():
            while pending:
                future = pending[0]
                value = future.result()
                pending.popleft()
                yield value
                del value, future
                submit()

        try:
            for _ in range(limit):
                submit()
            yield results()
        finally:
            for future in pending:
                future.cancel()
            # A failed or abandoned batch must finish before cache reuse/close.
            wait(pending)

    def _decode_rows(self, rows):
        decoded = [None] * len(rows)
        grouped = OrderedDict()
        for position, row in enumerate(rows):
            output, descriptor = self._prepare_row(row)
            if descriptor is None:
                decoded[position] = output
                continue
            payload = descriptor.video_descriptor
            grouped.setdefault(payload, []).append((descriptor.frame_index, position, output))

        def decode(decoder, frames):
            frames.sort(key=lambda frame: frame[0])
            if self.decode_batch_fn is not None:
                values = self.decode_batch_fn(
                    decoder,
                    [index for index, _, _ in frames],
                    [output for _, _, output in frames],
                )
                if len(values) != len(frames):
                    raise ValueError(
                        "decode_batch_fn must return one frame per row.")
            else:
                values = (
                    self.decode_fn(decoder, index, output)
                    for index, _, output in frames
                )
            for (_, position, output), value in zip(frames, values):
                output[self.output_column] = value
                decoded[position] = output

        if grouped:
            parallelism = min(self.decode_parallelism, self.max_open_videos, len(grouped))
            requests = OrderedDict(((payload,), frames) for payload, frames in grouped.items())
            executor = (self._decode_pool.get(min(self.decode_parallelism, self.max_open_videos))
                        if parallelism > 1 else None)
            with self._map_decoders(
                    requests, decode, parallelism, executor) as results:
                for _ in results:
                    pass
        return decoded

    def _prepare_row(self, row):
        if not isinstance(row, Mapping):
            raise ValueError("VideoFrameCollator expects row dictionaries.")
        if self.video_column not in row:
            raise ValueError(
                "Video column %r is missing from the row." % self.video_column
            )

        raw = row[self.video_column]
        output = dict(row)
        if raw is None:
            output[self.output_column] = None
            return output, None
        if hasattr(raw, "as_py"):
            raw = raw.as_py()
        if not VideoFrameDescriptor.is_video_frame_descriptor(raw):
            raise ValueError(
                "Video column %r must contain serialized "
                "VideoFrameDescriptor bytes from a .video file."
                % self.video_column
            )

        serialized = bytes(raw)
        descriptor = VideoFrameDescriptor.deserialize(serialized)
        if descriptor.serialize() != serialized:
            raise ValueError(
                "Video column %r must contain one exact serialized "
                "VideoFrameDescriptor without trailing bytes."
                % self.video_column
            )
        return output, descriptor

    def _decoder(self, descriptor, replica=0):
        cache_key = (descriptor, replica)
        resource = self._decoders.pop(cache_key, None)
        if resource is not None:
            self._decoders[cache_key] = resource
            return resource[0]

        # Release the oldest decoder's payload before admitting a new one.
        if len(self._decoders) >= self.max_open_videos:
            _, evicted = self._decoders.popitem(last=False)
            self._close_resource(evicted)

        stream = self._open_video_stream(descriptor)
        try:
            retained = sum(
                getattr(cached_stream, "video_prefetch_bytes", 0)
                for _, cached_stream in self._decoders.values())
            if 0 < descriptor.length <= self.prefetch_max_bytes - retained:
                payload = bytearray()
                while len(payload) < descriptor.length:
                    chunk = stream.read(descriptor.length - len(payload))
                    if not chunk:
                        raise IOError("Incomplete video payload during prefetch.")
                    payload.extend(chunk)
                del chunk
                stream = _PrefetchedVideo(payload, stream)
                del payload
            # Replica decoders share metadata, while their decode state stays separate.
            stream.video_metadata_cache = self._video_metadata_cache
            stream.video_metadata_key = (_VideoStorageScope(self.file_io), descriptor)
            stream.video_length = descriptor.length
            stream.video_moov_range = (getattr(descriptor, "moov_offset", 0),
                                       getattr(descriptor, "moov_length", 0))
            if callable(getattr(self.file_io, "read_ranges_coalesced", None)):
                stream.video_read_ranges = lambda ranges: self.file_io.read_ranges_coalesced(
                    [(descriptor.uri, descriptor.offset + offset, length)
                     for offset, length in ranges], self.range_parallelism)
            if getattr(stream, "video_prefetch_bytes", 0):
                # Indexed readers must use the prefetched payload too, rather
                # than issuing ranges against FileIO behind the decoder's back.
                def read_prefetched(ranges):
                    with stream.getbuffer() as payload:
                        return [bytes(payload[offset:offset + length])
                                for offset, length in ranges]
                stream.video_read_ranges = read_prefetched
                stream.video_length = descriptor.length

            decoder = self.decoder_factory(stream)
        except Exception:
            stream.close()
            raise
        resource = (decoder, stream)
        self._decoders[cache_key] = resource
        return decoder

    def _open_video_stream(self, descriptor):
        file_io = self.file_io
        if self._max_cached_video_files and descriptor.uri.endswith(".video"):
            import pyarrow.fs as pafs
            from pypaimon.catalog.rest.rest_token_file_io import RESTTokenFileIO
            from pypaimon.filesystem.pyarrow_file_io import PyArrowFileIO

            if type(file_io) is RESTTokenFileIO:
                file_io = file_io.file_io()
            # Arrow may raise ImportError for missing optional backends.
            if isinstance(file_io, PyArrowFileIO) and isinstance(
                    file_io.filesystem, vars(pafs).get("S3FileSystem", ())):
                if self._video_file_pool is None:
                    self._video_file_pool = _VideoFilePool(self._max_cached_video_files)
                cursor = self._video_file_pool.open(file_io, descriptor.uri)
                if cursor is not None:
                    try:
                        return _PooledVideoInputStream(cursor, descriptor.offset, descriptor.length)
                    except BaseException:
                        cursor.close()
                        raise
        return Blob.from_file(
            file_io, descriptor.uri, descriptor.offset, descriptor.length).new_input_stream()

    def _collate(self, rows):
        if self.collate_fn is not None:
            return self.collate_fn(rows)
        try:
            from torch.utils.data import default_collate
        except ImportError as error:
            raise ImportError(
                "VideoFrameCollator requires PyTorch for its default collate "
                "function; install pypaimon[torch] or pass collate_fn=."
            ) from error
        return default_collate(rows)

    def _ensure_process_local_cache(self):
        if not self._metadata_cache_owned:
            # Check before cleanup or replacement can finalize inherited indexes.
            self._video_metadata_cache._ensure_process_local()
        pid = os.getpid()
        if self._owner_pid == pid:
            return
        # A forked worker owns duplicate descriptors for any inherited file
        # handles. Closing them here affects only the worker's copies.
        try:
            self.close()
        finally:
            self._video_metadata_cache = VideoMetadataCache()
            self._metadata_cache_owned = True
            self._owner_pid = pid

    @staticmethod
    def _close_resource(resource):
        decoder, stream = resource
        close = getattr(decoder, "close", None)
        try:
            if close is not None:
                close()
        finally:
            stream.close()
