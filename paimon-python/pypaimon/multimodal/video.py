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
from contextlib import ExitStack, closing, contextmanager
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


class _SequentialVideoInput:
    """Expose only read so FFmpeg cannot seek during probing or demuxing."""

    def __init__(self, source):
        self.source = source
        self.replay = None
        self.first_chunk = None
        self.prefix = None

    def read(self, size):
        if self.prefix is not None:
            data = self.prefix.read(size)
            if data:
                return data
            self.prefix = None
        data = self.source.read(size)
        if self.replay is not None:
            self.replay.write(data)
        elif data:
            self.first_chunk = data if self.first_chunk is None else b""
        return data


# Older MOV demuxers discard the composition time table for larger offsets.
_LEGACY_CTTS_LIMIT = 1 << 28
# Allow headroom for decoder buffering beyond frame reordering, but bound
# the queue if a missing frame prevents packets from being emitted.
_MAX_PENDING_HEVC_PACKETS = 64
# HEVC Annex A.4.2 allows up to 16 decoded pictures, including the current one.
_MAX_HEVC_DELAY = 15


def _hevc_packets(container, time_base):
    """Yield packets in decode order once their presentation order is known."""
    pending = {}
    ordinals = {}
    received = presented = emitted = 0
    for packet in container.demux(video=0):
        if packet.size:
            # Carry decode order through the decoder, including B-frame reordering.
            packet.pts = received
            packet.dts = None
            packet.time_base = time_base
            pending[received] = packet
            received += 1
        # The final empty packet flushes delayed frames.
        for frame in packet.decode():
            identity = frame.pts
            if frame.is_corrupt or identity not in pending or identity in ordinals:
                raise ValueError("Cannot determine raw HEVC frame order.")
            ordinals[identity] = presented
            presented += 1
        while emitted in ordinals:
            yield pending.pop(emitted), ordinals.pop(emitted)
            emitted += 1
        # A missing frame must not cause us to retain the rest of the video.
        if len(pending) > _MAX_PENDING_HEVC_PACKETS:
            raise ValueError("Too many pending raw HEVC packets.")
    if not emitted or pending:
        raise ValueError("Raw HEVC must contain one decodable frame per packet.")


class _HevcOrderError(Exception):
    """Packet timing is inconclusive. Retry the import with the decoder."""


def _ordered_hevc_packets(container, parser):
    """Stream packets in decode order with their display ordinals."""
    received = emitted = first_missing = 0
    seen = set()
    duration = origin = None
    av = _require_video_av()
    for packet in container.demux(video=0):
        if packet.size:
            if not received:
                duration = packet.duration
            if duration is None or duration <= 0 or packet.duration != duration or packet.is_corrupt:
                raise _HevcOrderError
            packet.dts = received * duration
            packet.pts = None
            received += 1
        try:
            packets = parser.filter(packet if packet.size else None)
        except (ValueError, av.error.FFmpegError) as exc:
            raise _HevcOrderError from exc
        for parsed in packets:
            if (not received or parsed.dts != emitted * duration or parsed.pts is None
                    or parsed.is_corrupt or parsed.is_discard):
                raise _HevcOrderError
            if not emitted:
                origin = parsed.pts
            ordinal, remainder = divmod(parsed.pts - origin, duration)
            if remainder or not first_missing <= ordinal < received or ordinal in seen:
                raise _HevcOrderError
            seen.add(ordinal)
            while first_missing in seen:
                seen.remove(first_missing)
                first_missing += 1
            emitted += 1
            yield parsed, ordinal
        if received - first_missing > _MAX_PENDING_HEVC_PACKETS:
            raise _HevcOrderError
    if not received or first_missing != received:
        raise _HevcOrderError


def _timed_hevc_packets(container, time_base, replay, validate_frames):
    parser = None
    if not validate_frames and replay is None:
        av = _require_video_av()
        try:
            parser = av.bitstream.BitStreamFilterContext("dts2pts", container.streams.video[0])
        except (AttributeError, ValueError, av.error.FFmpegError):
            # Older PyAV/FFmpeg builds lack the filter or its HEVC support.
            pass
    packets = (_hevc_packets(container, time_base) if parser is None else
               _ordered_hevc_packets(container, parser))
    if replay is None:
        for index, (packet, pts) in enumerate(packets):
            yield packet, pts, index - _MAX_HEVC_DELAY
        return

    # B-frames can first appear arbitrarily late. Determine the minimum DTS
    # lead across the entire input before writing any packets in this case.
    from array import array
    ordinals = array("q")
    delay = 0
    for _, pts in packets:
        delay = max(delay, len(ordinals) - pts)
        ordinals.append(pts)
    replay.seek(0)
    with _require_video_av().open(replay, "r", format="hevc") as saved:
        index = 0
        for packet in saved.demux(video=0):
            if packet.size:
                if index >= len(ordinals):
                    raise ValueError("Raw HEVC packet count changed during remux.")
                yield packet, ordinals[index], index - delay
                index += 1
        if index != len(ordinals):
            raise ValueError("Raw HEVC packet count changed during remux.")


def _remux_raw_hevc(source, output_path, time_base, validate_frames):
    """Retry with the decoder if packet timing cannot establish frame order."""
    with source.new_input_stream() as stream:
        raw = _SequentialVideoInput(stream)
        try:
            return _mux_hevc(raw, output_path, time_base, validate_frames)
        except _HevcOrderError:
            # Replay the first buffer in place, even for forward-only streams.
            if raw.first_chunk:
                raw.prefix = io.BytesIO(raw.first_chunk)
                return _mux_hevc(raw, output_path, time_base, True)

    # Later failures require a fresh stream from the same descriptor.
    with source.new_input_stream() as stream:
        return _mux_hevc(_SequentialVideoInput(stream), output_path, time_base, True)


def _mux_hevc(raw, output_path, time_base, validate_frames):
    av = _require_video_av()
    with ExitStack() as stack:
        # Large tick counts can overflow the composition offset with a fixed
        # lead. Cache only these inputs for local replay without a second decode.
        replay = None
        # PTS may advance by the pending window in addition to the DTS lead.
        max_offset = (_MAX_PENDING_HEVC_PACKETS + _MAX_HEVC_DELAY) * time_base.numerator
        if max_offset > _LEGACY_CTTS_LIMIT:
            import tempfile
            replay = stack.enter_context(tempfile.SpooledTemporaryFile(max_size=1024 * 1024))
        # Each PyArrow S3 read can issue a range GET. Keep the previous 1 MiB read size.
        raw.replay = replay
        container = stack.enter_context(av.open(raw, buffer_size=1024 * 1024))
        if container.format.name != "hevc" or len(container.streams) != 1:
            raise ValueError("source_fps is only supported for a raw H.265/HEVC stream.")
        # Represent the edit list duration exactly even at fractional frame rates.
        scale = str(time_base.denominator)
        options = {"movie_timescale": scale, "video_track_timescale": scale}
        packets = _timed_hevc_packets(container, time_base, replay, validate_frames)
        with av.open(output_path, "w", format="mp4", options=options) as output, closing(packets):
            if hasattr(output, "add_stream_from_template"):
                stream = output.add_stream_from_template(container.streams.video[0], opaque=True)
            else:
                stream = output.add_stream(template=container.streams.video[0])
            output.start_encoding()
            ticks = time_base / stream.time_base
            if ticks.denominator != 1:
                raise ValueError("MP4 cannot represent source_fps exactly.")
            last_duration = None
            count = 0
            for packet, pts, dts in packets:
                if dts > pts:
                    raise ValueError("Raw HEVC reorder delay exceeds the available DTS lead.")
                # Keep PyAV 12's read-only duration; bound the AVRational denominator.
                duration = packet.duration
                if duration is None or duration <= 0:
                    raise ValueError("Raw HEVC packet has no duration.")
                if duration != last_duration:
                    exact = time_base / duration
                    bounded = exact.limit_denominator(2147483647)
                    error = abs(bounded - exact) * duration
                    last_duration = duration
                # Every PTS/DTS and duration must round to the same MP4 tick.
                if (bounded <= 0 or bounded.numerator > 2147483647
                        or (error and error * max(pts + 1, abs(dts)) >= stream.time_base / 2)):
                    raise ValueError("Cannot represent raw HEVC timestamps exactly in MP4.")
                if (pts - dts) * ticks.numerator > _LEGACY_CTTS_LIMIT:
                    raise ValueError("HEVC composition offset exceeds the limit supported by older FFmpeg readers.")
                packet.pts = pts * duration
                packet.dts = dts * duration
                packet.time_base = bounded
                packet.stream = stream
                output.mux(packet)
                count += 1
    # Read the finalized MP4 sample count without decoding the video again.
    with av.open(output_path) as mp4:
        if mp4.streams.video[0].frames != count:
            raise ValueError("HEVC frame count changed during remux.")
    return count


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
