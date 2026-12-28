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

"""Build a standalone MP4 header and one exact source byte range, with no media decoding."""

import struct
from dataclasses import dataclass, field

import numpy as np

from pypaimon.multimodal.mp4 import (
    _boxes,
    _child,
    _runs,
    _sample_offsets,
    _timeline,
    _uint,
)

# The first multipart part must be larger than the OSS minimum (100 KiB).
HEADER_FLOOR = 128 * 1024


class VideoClipError(ValueError):
    """The requested frames cannot be copied without changing encoded video data."""


@dataclass(frozen=True)
class VideoCopyPlan:
    """The MP4 header followed by exactly length bytes at offset in the source object."""

    header: bytes = field(repr=False)
    offset: int  # absolute offset, including the Paimon payload offset
    length: int
    frames: int
    width: int
    height: int


def _require(ok, code):
    if not ok:
        raise VideoClipError(code)


def _box(kind, *data):
    payload = b"".join(data)
    return struct.pack(">I4s", 8 + len(payload), kind) + payload


def _full(kind, *numbers):
    return _box(kind, struct.pack(">" + str(len(numbers) + 1) + "I", 0, *numbers))


def _update_duration(kind, raw, scale, duration):
    header = bytearray(raw)
    _require(header[0] in (0, 1), "unsupported_time_header")
    pos = 20 if header[0] else 12
    if kind in (b"mvhd", b"mdhd"):
        struct.pack_into(">I", header, pos, scale)
        pos += 4
    else:  # tkhd has track_id and a reserved word before duration
        pos += 8
    struct.pack_into(">Q" if header[0] else ">I", header, pos, duration)
    return _box(kind, header)


def _read_at(view, pos, n):
    view.seek(int(pos))
    buf = view.read(int(n))
    _require(len(buf) == n, "short_index_read")
    return buf


def _check_idr(view, entry, offset, size):
    """Reject open GOPs. Inspect just length prefixes and NAL headers of the first sample."""
    codec = bytes(entry[4:8])
    _require(codec in (b"avc1", b"avc3", b"hvc1", b"hev1"), "unsupported_codec")
    avc = codec in (b"avc1", b"avc3")
    config = _child(entry[86:], b"avcC" if avc else b"hvcC")
    size_bytes = (config[4 if avc else 21] & 3) + 1
    pos = offset
    for _ in range(64):
        _require(pos + size_bytes < offset + size, "invalid_nal_length")
        data = _read_at(view, pos, size_bytes + 1)
        length = int.from_bytes(data[:-1], "big")
        pos += size_bytes + length
        _require(length and pos <= offset + size, "invalid_nal_length")
        kind = data[-1] & 31 if avc else (data[-1] >> 1) & 63
        if (avc and 1 <= kind <= 5) or (not avc and kind <= 31):
            _require(kind in ((5,) if avc else (19, 20)), "not_idr")
            return
    raise VideoClipError("no_idr")


def build_plan(view, descriptor, count, width=None, height=None):
    """Read MP4 metadata and NAL headers only. Preserve sample bytes and timing."""
    try:
        return _build(view, descriptor, count, width, height)
    except VideoClipError:
        raise
    except (IndexError, ValueError, OverflowError, struct.error) as exc:
        raise VideoClipError("unsupported_mp4_index") from exc


def _build(v, d, n, width, height):
    first = d.frame_index
    pts, durations, scale, video_index, (moov_pos, moov_len), keys = _timeline(v, d.length, with_index=True)
    if n is None:
        n = len(pts) - first
    _require(0 <= first < first + n <= len(pts), "bad_frame_range")
    kind, moov = next(_boxes(_read_at(v, moov_pos, moov_len)))
    _require(kind == b"moov", "missing_moov")
    tracks = [body for name, body in _boxes(moov) if name == b"trak"]
    track = tracks[video_index]
    mdia = _child(track, b"mdia")
    minf = _child(mdia, b"minf")
    stbl = _child(minf, b"stbl")
    stsd = _child(stbl, b"stsd")
    _require(_uint(stsd, 4) == 1, "sample_description_change")
    entry = stsd[8:]
    _require(_uint(entry, 0) == len(entry) and len(entry) > 86, "bad_sample_entry")
    _require(struct.unpack_from(">H", entry, 14)[0] == 1, "external_media_reference")
    w, h = struct.unpack_from(">HH", entry, 32)
    _require(
        w > 0 and h > 0 and ((width, height) == (None, None) or (w, h) == (width, height)),
        "resize_needed",
    )

    # Copy the entire payload verbatim, including other tracks and variable timing.
    # The descriptor excludes the enclosing object's prefix and footer.
    if first == 0 and n == len(pts):
        _require(_read_at(v, 4, 4) == b"ftyp", "missing_ftyp")
        return VideoCopyPlan(b"", d.offset, d.length, n, w, h)

    _require(len(tracks) == 1, "multiple_tracks")
    _require(np.any(keys[:, 0] == first), "not_keyframe")
    _require(
        all(
            k
            in {
                b"stsd",
                b"stts",
                b"ctts",
                b"stss",
                b"stsz",
                b"stsc",
                b"stco",
                b"co64",
                b"sdtp",
                b"free",
            }
            for k, _ in _boxes(stbl)
        ),
        "unsupported_sample_table",
    )
    timescale = int(scale)
    step = int(durations[0])
    _require(np.all(durations == step) and np.all(np.diff(pts) == step), "variable_frame_rate")
    # Build both directions of the presentation-order to decode-order mapping.
    # Clip boundaries must enclose exactly one contiguous sequence of packets.
    order = np.arange(len(pts), dtype=np.int64)
    ctts = _child(stbl, b"ctts", required=False)
    if ctts is not None:
        repeats, delta = _runs(ctts, composition=True)
        order = np.argsort(order * step + np.repeat(delta, repeats), kind="stable")
    chosen = order[first:first + n]
    lo = int(chosen[0])
    hi = lo + n
    _require(chosen.min() == lo and chosen.max() == hi - 1, "boundary_crosses_reordered_frames")
    offsets = _sample_offsets(stbl, len(pts), d.length)
    size_table = _child(stbl, b"stsz")
    fixed = _uint(size_table, 4)
    sizes = (
        np.full(n, fixed, dtype=">u4")
        if fixed
        else np.frombuffer(size_table, dtype=">u4", count=n, offset=12 + 4 * lo)
    )
    _require(np.all(np.diff(offsets[lo:hi]) == sizes[:-1]), "non_contiguous_samples")
    start = int(offsets[lo])
    length = int(sizes.sum())
    _require(0 < length < 2**32 - 8 and 0 <= start < start + length <= d.length, "bad_byte_extent")

    _check_idr(v, entry, start, int(sizes[0]))

    # Rebase the track to PTS=0, retaining B-frame display order via ctts and elst.
    presentation = np.argsort(chosen)
    displacement = (presentation - np.arange(n)) * step
    delay = int(-displacement.min())
    timing = edits = b""
    duration = n * step
    if delay:
        values = displacement + delay
        indices = np.r_[0, np.flatnonzero(np.diff(values)) + 1, n]
        runs = np.column_stack([np.diff(indices), values[indices[:-1]]])
        timing = _box(b"ctts", struct.pack(">II", 0, len(runs)), runs.astype(">u4").tobytes())
        edits = _box(b"edts", _full(b"elst", 1, duration, delay, 65536))
    sync = _child(stbl, b"stss", required=False)
    stss = b""
    if sync is not None:
        ids = np.frombuffer(sync, dtype=">u4", offset=8).astype(np.int64) - 1
        ids = ids[(ids >= lo) & (ids < hi)] - lo + 1
        _require(len(ids) > 0 and ids[0] == 1, "non_sync_decode_start")
        stss = _box(b"stss", struct.pack(">II", 0, len(ids)), ids.astype(">u4").tobytes())

    fsize, ftype = struct.unpack(">I4s", _read_at(v, 0, 8))
    _require(ftype == b"ftyp" and 16 <= fsize <= 4096, "missing_ftyp")
    ftyp = _read_at(v, 0, fsize)

    def render(chunk_start):
        sample_table = _box(
            b"stbl",
            _box(b"stsd", stsd),
            _full(b"stts", 1, n, step),
            stss,
            timing,
            _full(b"stsc", 1, 1, n, 1),
            _box(b"stsz", struct.pack(">III", 0, 0, n), sizes.tobytes()),
            _full(b"stco", 1, chunk_start),
        )
        new_minf = _box(
            b"minf",
            _box(b"vmhd", _child(minf, b"vmhd")),
            _box(b"dinf", _full(b"dref", 1, 12, 0x75726C20, 1)),
            sample_table,
        )
        new_mdia = _box(
            b"mdia",
            _update_duration(b"mdhd", _child(mdia, b"mdhd"), timescale, duration),
            _box(b"hdlr", _child(mdia, b"hdlr")),
            new_minf,
        )
        new_track = _box(
            b"trak",
            _update_duration(b"tkhd", _child(track, b"tkhd"), timescale, duration),
            edits,
            new_mdia,
        )
        return ftyp + _box(
            b"moov", _update_duration(b"mvhd", _child(moov, b"mvhd"), timescale, duration), new_track
        )

    prefix_size = max(HEADER_FLOOR, len(render(0)) + 16)
    header = render(prefix_size)
    header += _box(b"free", bytes(prefix_size - len(header) - 16)) + struct.pack(
        ">I4s", length + 8, b"mdat"
    )
    _require(len(header) == prefix_size, "bad_header_size")
    return VideoCopyPlan(header, d.offset + start, length, n, w, h)
