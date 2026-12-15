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

import io
import re
import struct
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

import numpy as np

from pypaimon.common.file_io import _coalesce_ranges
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
_HEADER_BATCH = 128
_MP4V_PREFIX = 32
# Allow small coded samples to share a request without pulling large frame bodies.
_MP4V_GAP_BUDGET = 2048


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
    read_at = getattr(view, "video_read_at", None)
    if read_at is None:
        view.seek(int(pos))
        buf = view.read(int(n))
    else:
        buf = read_at(int(pos), int(n))
    _require(len(buf) == n, "short_index_read")
    return buf


def _batches(values):
    for start in range(0, len(values), _HEADER_BATCH):
        yield values[start:start + _HEADER_BATCH]


def _check_headers(view, batches, check, workers=16):
    # Only position-based reads can safely share an OSS stream. Bound the
    # number of queued requests and drain running reads before closing it.
    if getattr(view, "video_read_at", None) is None or workers == 1:
        for batch in batches:
            for item in batch:
                check(item)
        return
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for batch in batches:
            if len(batch) == 1:
                check(batch[0])
            else:
                list(pool.map(check, batch))


def _bit_reader(data, error):
    """Read the bounded prefix of a codec header, MSB first."""
    value = int.from_bytes(data, "big")
    left = len(data) * 8

    def read(width):
        nonlocal left
        left -= width
        _require(left >= 0, error)
        return (value >> left) & ((1 << width) - 1)

    return read


def _check_av1_sequence(prefix):
    # AV1 section 5.5.1. The key frame may belong to the base layer even
    # when the sequence header advertises other temporal or spatial layers.
    read = _bit_reader(prefix, "invalid_av1_sequence")
    read(4)  # seq_profile, still_picture
    _require(not read(1), "unsupported_av1_reduced_header")
    if read(1):  # timing_info_present_flag
        read(64)  # num_units_in_display_tick, time_scale
        if read(1):  # equal_picture_interval
            zeros = 0
            while not read(1):  # num_ticks_per_picture_minus_1, coded as uvlc()
                zeros += 1
                _require(zeros < 32, "invalid_av1_sequence")
            read(zeros)
        if read(1):  # decoder_model_info_present_flag
            read(5 + 32 + 5 + 5)
    read(1)  # initial_display_delay_present_flag
    _require(read(5) == 0, "unsupported_av1_layer")  # operating_points_cnt_minus_1
    # No scalability information, or just temporal layer 0 and spatial layer 0.
    _require(read(12) in (0, 0x101), "unsupported_av1_layer")


def _av1_obus(view, offset, size):
    """Yield OBU types and bounded payload prefixes without reading entire frames."""
    end = offset + size
    for _ in range(64):
        if offset == end:
            return
        # Up to 10 bytes of OBU framing and 25 through operating_point_idc.
        buf = _read_at(view, offset, min(35, end - offset))
        tag = buf[0]
        _require(not (tag & 0x81), "invalid_av1_obu")
        kind = (tag >> 3) & 15
        pos = 1
        if tag & 4:
            _require(len(buf) > 1 and buf[1] == 0, "unsupported_av1_layer")
            pos += 1
        if tag & 2:
            length = 0
            for shift in range(0, 56, 7):
                _require(pos < len(buf), "invalid_av1_size")
                b = buf[pos]
                pos += 1
                length |= (b & 127) << shift
                if (b & 128) == 0:
                    break
            else:
                raise VideoClipError("invalid_av1_size")
        else:
            # Only the final OBU can omit its size.
            length = end - offset - pos
        offset += pos + length
        _require(offset <= end, "invalid_av1_size")
        yield kind, buf[pos:pos + length]
    _require(offset == end, "too_many_av1_obus")


def _check_av1_start(view, offset, size):
    """AV1 ISOBMFF section 2.4 requires an in-band sequence header and a shown key frame."""
    sequence = False
    for kind, prefix in _av1_obus(view, offset, size):
        if kind == 1:  # OBU_SEQUENCE_HEADER
            _require(not sequence, "invalid_av1_sequence")
            _check_av1_sequence(prefix)
            sequence = True
        elif kind in (3, 6):  # OBU_FRAME_HEADER or OBU_FRAME
            _require(sequence, "missing_av1_sequence")
            # show_existing_frame=0, frame_type=KEY_FRAME (00), show_frame=1.
            _require(prefix and prefix[0] & 0xF0 == 0x10, "not_av1_keyframe")
            return
        else:
            _require(kind in (2, 5, 15), "invalid_av1_obu")
    raise VideoClipError("no_av1_frame")


def _descriptor_body(data, tag):
    """Read one ISO/IEC 14496-1 descriptor, respecting its parent's bounds."""
    _require(len(data) >= 2 and data[0] == tag, "invalid_esds")
    length = 0
    for i, b in enumerate(data[1:5], 2):
        length = (length << 7) | (b & 127)
        if (b & 128) == 0:
            _require(i + length <= len(data), "invalid_esds")
            return data[i:i + length]
    raise VideoClipError("invalid_esds")


def _mp4v_time_resolution(entry):
    # mp4v can carry other object types. Require an MPEG-4 Visual stream with
    # self-contained decoder configuration in the sample description we copy.
    esds = _child(entry[86:], b"esds")
    _require(esds[:4] == bytes(4), "invalid_esds")
    es = _descriptor_body(esds[4:], 3)
    _require(len(es) >= 3 and (es[2] & 0xE0) == 0, "unsupported_es_flags")
    decoder = _descriptor_body(es[3:], 4)
    _require(len(decoder) >= 13 and decoder[0] == 0x20 and decoder[1] >> 2 == 4, "unsupported_codec")
    config = _descriptor_body(decoder[13:], 5)
    # A single Simple Object Type VOL excludes B-VOPs and inter-layer references.
    layers = re.finditer(rb"\x00\x00\x01[\x20-\x2f]", config)
    vol = next(layers, None)
    _require(vol is not None and next(layers, None) is None, "invalid_mp4v_vol")
    # Stop at the next start code even if this header is truncated.
    prefix = bytes(config[vol.end():vol.end() + 20]).partition(b"\x00\x00\x01")[0]
    read = _bit_reader(prefix, "short_mp4v_header")
    read(1)  # random_accessible_vol
    _require(read(8) == 1, "unsupported_mp4v_object")
    if read(1):  # is_object_layer_identifier
        read(7)
    if read(4) == 15:  # extended pixel aspect ratio
        read(16)
    if read(1):  # vol_control_parameters
        read(3)
        if read(1):  # vbv_parameters
            read(79)
    _require(read(3) == 1, "invalid_mp4v_vol")  # rectangular shape and marker
    resolution = read(16)
    _require(resolution > 0 and read(1) == 1, "invalid_mp4v_vol")
    return resolution


def _check_mp4v_sample(buf, resolution, *, require_intra):
    """Check one I- or P-VOP, optionally preceded by a Group of VOPs header."""
    if buf.startswith(b"\x00\x00\x01\xb3"):
        _require(len(buf) >= 7 and buf[5] & 0x10, "invalid_mp4v_gov")
        buf = buf[7:]
    _require(buf.startswith(b"\x00\x00\x01\xb6"), "missing_mp4v_vop")
    read = _bit_reader(buf[4:], "short_mp4v_header")
    coding_type = read(2)
    if require_intra:
        _require(coding_type == 0, "not_mp4v_intra")
    _require(coding_type in (0, 1), "unsupported_mp4v_vop")
    while read(1):  # unary modulo_time_base
        pass
    _require(read(1) == 1, "invalid_mp4v_marker")
    _require(read(max(1, (resolution - 1).bit_length())) < resolution, "invalid_mp4v_time")
    _require(read(2) == 3, "uncoded_mp4v_vop")  # marker bit and vop_coded


def _mp4v_spans(offsets, sizes, max_gap, max_block):
    # Apply FileIO's limits to this one open payload. Also bound the extra
    # bytes across the whole prefix to one block, prorated over the batches.
    budget = min(max_block, len(sizes) * _MP4V_GAP_BUDGET)
    for batch in _batches(range(len(sizes))):
        items = [(i, None, int(offsets[i]), min(_MP4V_PREFIX, int(sizes[i]))) for i in batch]
        items.sort(key=lambda item: item[2])
        # Prefer closing the smallest gaps. Each closed gap saves one read.
        gaps = sorted(b[2] - a[2] - a[3] for a, b in zip(items, items[1:]))
        remaining = budget * len(items) // len(sizes)
        limit = max_gap
        for gap in gaps:
            if gap > remaining:
                limit = min(limit, gap - 1)
                break
            remaining -= max(0, gap)
        yield _coalesce_ranges(items, limit, max_block)


def _check_mp4v_samples(view, entry, offsets, sizes, first):
    resolution = _mp4v_time_resolution(entry)
    limits = getattr(view, "video_coalesce_limits", None)
    max_gap, max_block, lanes = limits() if limits else (1 << 20, 8 << 20, 16)

    def check_span(span):
        _, start, length, members = span
        data = _read_at(view, start, length)
        for i, pos, size in members:
            # Never let a truncated sample borrow bytes from the next one.
            prefix = data[pos - start:pos - start + size]
            _check_mp4v_sample(prefix, resolution, require_intra=i in (0, first))

    batches = _mp4v_spans(offsets, sizes, max_gap, max_block)
    _check_headers(view, batches, check_span, min(16, lanes))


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
    """Read the MP4 index and codec headers. Preserve sample bytes and timing."""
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
    codec = bytes(entry[4:8])
    ctts = _child(stbl, b"ctts", required=False)
    if ctts is not None:
        _require(codec != b"av01", "unsupported_av1_reordering")
        _require(codec != b"mp4v", "unsupported_mp4v_reordering")
        repeats, delta = _runs(ctts, composition=True)
        order = np.argsort(order * step + np.repeat(delta, repeats), kind="stable")
    chosen = order[first:first + n]
    lo = int(chosen[0])
    hi = lo + n
    _require(chosen.min() == lo and chosen.max() == hi - 1, "boundary_crosses_reordered_frames")
    offsets = _sample_offsets(stbl, len(pts), d.length)
    size_table = _child(stbl, b"stsz")
    fixed = _uint(size_table, 4)
    sample_sizes = (
        np.broadcast_to(np.array(fixed, dtype=">u4"), (hi,))
        if fixed
        else np.frombuffer(size_table, dtype=">u4", count=hi, offset=12)
    )
    sizes = sample_sizes[lo:hi]
    _require(np.all(np.diff(offsets[lo:hi]) == sizes[:-1]), "non_contiguous_samples")
    start = int(offsets[lo])
    length = int(sizes.sum())
    _require(0 < length < 2**32 - 8 and 0 <= start < start + length <= d.length, "bad_byte_extent")

    if codec == b"mp4v":
        # An uncoded VOP occupies a sample but produces no decoded frame.
        # Even one before the cut shifts every later frame ordinal.
        _check_mp4v_samples(v, entry, offsets, sample_sizes, lo)
    elif codec == b"av01":
        config = _child(entry[86:], b"av1C")
        _require(len(config) >= 4 and config[0] == 0x81, "invalid_av1_config")
        if len(config) > 4:
            for kind, prefix in _av1_obus(io.BytesIO(config[4:]), 0, len(config) - 4):
                if kind == 1:
                    _check_av1_sequence(prefix)

        # A clip can contain several coded video sequences.
        def check_sequence(i):
            _check_av1_start(v, int(offsets[i]), int(sample_sizes[i]))

        sync_indices = keys[:, 0]
        _check_headers(v, _batches(sync_indices[(lo <= sync_indices) & (sync_indices < hi)]), check_sequence)
    else:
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
