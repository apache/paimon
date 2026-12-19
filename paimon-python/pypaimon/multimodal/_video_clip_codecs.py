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

"""Validate the encoded samples used by the MP4 clip planner."""

import io
import re
from concurrent.futures import ThreadPoolExecutor

import numpy as np

from pypaimon.common.file_io import _coalesce_ranges
from pypaimon.multimodal.mp4 import _child

_HEADER_BATCH = 128
_MP4V_PREFIX = 32
_AV1_PREFIX = 64
_AV1_MAX_SEQUENCE = 4096
_GAP_BUDGET_PER_HEADER = 2048


class VideoClipError(ValueError):
    """The requested frames cannot be copied without changing encoded video data."""


def _require(ok, code):
    if not ok:
        raise VideoClipError(code)


def _read_at(view, pos, n):
    read_at = getattr(view, "video_read_at", None)
    if read_at is None:
        view.seek(int(pos))
        buf = view.read(int(n))
    else:
        buf = read_at(int(pos), int(n))
    _require(len(buf) == n, "short_index_read")
    return buf


def _header_spans(indices, offsets, sizes, prefix_size, max_gap, max_block):
    """Coalesce prefixes in one payload, with an additional budget for gap bytes."""
    budget = min(max_block, len(indices) * _GAP_BUDGET_PER_HEADER)
    for start in range(0, len(indices), _HEADER_BATCH):
        batch = indices[start:start + _HEADER_BATCH]
        items = [(i, None, int(offsets[i]), min(prefix_size, int(sizes[i]))) for i in batch]
        items.sort(key=lambda item: item[2])
        remaining = budget * len(items) // len(indices)

        # Pay for individual gaps. A single size threshold would discard all
        # equal gaps if the budget fell just short of covering the last one.
        gaps = [(b[2] - a[2] - a[3], j) for j, (a, b) in enumerate(zip(items, items[1:]))]
        joined = set()
        for gap, j in sorted(gaps):
            if gap > max_gap or gap > remaining:
                break
            remaining -= max(0, gap)
            joined.add(j)

        spans = []
        first = 0
        for j in range(len(items)):
            if j not in joined:
                spans.extend(_coalesce_ranges(items[first:j + 1], max_gap, max_block))
                first = j + 1
        yield spans


def _check_headers(view, indices, offsets, sizes, prefix_size, check):
    limits = getattr(view, "video_coalesce_limits", None)
    max_gap, max_block, lanes = limits() if limits else (1 << 20, 8 << 20, 16)

    def check_span(span):
        _, start, length, members = span
        data = memoryview(_read_at(view, start, length))
        for i, pos, _ in members:
            # Reuse gap bytes already fetched, but never borrow from the next sample.
            relative = pos - start
            check(i, data[relative:relative + int(sizes[i])])

    batches = _header_spans(indices, offsets, sizes, prefix_size, max_gap, max_block)
    # Only position-based reads can safely share an OSS stream.
    if getattr(view, "video_read_at", None) is None or lanes == 1:
        for batch in batches:
            for span in batch:
                check_span(span)
        return
    with ThreadPoolExecutor(max_workers=min(16, lanes)) as pool:
        for batch in batches:
            if len(batch) == 1:
                check_span(batch[0])
            else:
                list(pool.map(check_span, batch))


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
    read = _bit_reader(prefix[:25], "invalid_av1_sequence")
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


def _av1_obus(view, offset, size, initial=b""):
    """Yield sequence headers and the first payload byte of frame OBUs."""
    end = offset + size
    base, window = offset, initial

    def prefix(n, lookahead=0):
        nonlocal base, window
        _require(n <= end - offset, "invalid_av1_size")
        start = offset - base
        buf = window[start:start + n]
        if len(buf) < n:
            # Read ahead only when a required field is missing.
            need = min(max(lookahead, n), end - offset)
            window = bytes(buf) + _read_at(view, offset + len(buf), need - len(buf))
            base = offset
            buf = window[:n]
        return buf

    for _ in range(64):
        if offset == end:
            return
        # Allow up to 10 bytes of framing plus 25 through operating_point_idc
        # for a sequence header, or one payload byte for a frame.
        tag = prefix(1, 35)[0]
        _require(not (tag & 0x81), "invalid_av1_obu")
        kind = (tag >> 3) & 15
        lookahead = 35 if kind == 1 else 11
        pos = 1
        if tag & 4:
            _require(prefix(2, lookahead)[1] == 0, "unsupported_av1_layer")
            pos += 1
        if tag & 2:
            length = 0
            for shift in range(0, 56, 7):
                b = prefix(pos + 1, lookahead)[pos]
                pos += 1
                length |= (b & 127) << shift
                if (b & 128) == 0:
                    break
            else:
                raise VideoClipError("invalid_av1_size")
        else:
            # Only the final OBU can omit its size.
            length = end - offset - pos
        _require(pos + length <= end - offset, "invalid_av1_size")
        if kind == 1:
            # Compare repeated sequence headers in full, including bytes after
            # the operating point. Never trust an unbounded declared size.
            _require(length <= _AV1_MAX_SEQUENCE, "invalid_av1_sequence")
            yield kind, prefix(pos + length)[pos:]
        elif kind in (3, 6):
            yield kind, prefix(pos + min(1, length))[pos:]
        else:
            yield kind, b""
        offset += pos + length
    _require(offset == end, "too_many_av1_obus")


def _check_av1_start(view, offset, size, initial=b"", *, sync=True, single_frame=False):
    """Validate random access and, for a partial GOP, exclude hidden frames."""
    sequence = None
    shown = False
    for kind, payload in _av1_obus(view, offset, size, initial):
        if kind == 1:  # OBU_SEQUENCE_HEADER
            _check_av1_sequence(payload)
            _require(sequence is None or sequence == payload, "invalid_av1_sequence")
            sequence = payload
        elif kind in (3, 6):  # OBU_FRAME_HEADER or OBU_FRAME
            _require(not shown, "unsafe_av1_end")
            if sync:
                _require(sequence is not None, "missing_av1_sequence")
                # show_existing_frame=0, frame_type=KEY_FRAME (00), show_frame=1.
                _require(payload and payload[0] & 0xF0 == 0x10, "not_av1_keyframe")
            if not single_frame:
                return
            # Require show_existing_frame=0 and show_frame=1 for every picture.
            _require(payload and payload[0] & 0x90 == 0x10, "unsafe_av1_end")
            shown = True
        else:
            _require(kind in (2, 5, 15) or (kind == 4 and shown), "invalid_av1_obu")
    _require(shown, "no_av1_frame")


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


def check_samples(view, entry, offsets, sizes, first, sync_indices, *, stop=None):
    """Validate a cut from first to stop (exclusive) within the sample tables."""
    if stop is None:
        stop = len(sizes)
    codec = bytes(entry[4:8])
    if codec == b"mp4v":
        # An uncoded VOP occupies a sample but produces no decoded frame.
        # Even one before the cut shifts every later frame ordinal.
        resolution = _mp4v_time_resolution(entry)

        def check_vop(i, window):
            _check_mp4v_sample(bytes(window[:_MP4V_PREFIX]), resolution, require_intra=i in (0, first))

        _check_headers(view, range(stop), offsets, sizes, _MP4V_PREFIX, check_vop)
    elif codec == b"av01":
        config = _child(entry[86:], b"av1C")
        _require(len(config) >= 4 and config[0] == 0x81, "invalid_av1_config")
        if len(config) > 4:
            obus = _av1_obus(io.BytesIO(config[4:]), 0, len(config) - 4)
            for index, (kind, payload) in enumerate(obus):
                if kind == 1:
                    _require(index == 0, "invalid_av1_config")
                    _check_av1_sequence(payload)

        # A shown key frame resets all references. Verify the next sync
        # sample when it supplies the end boundary, without copying it.
        selected = sync_indices[(first <= sync_indices) & (sync_indices <= stop)]
        _require(len(selected) and selected[0] == first, "not_keyframe")
        last_sync = int(selected[-1])
        partial = last_sync < stop < len(sizes)
        if partial:
            # A sample can carry pictures displayed much later. Check every
            # sample in the unfinished GOP, including its first sync sample.
            selected = np.concatenate((selected, np.arange(last_sync + 1, stop)))

        def check_sequence(i, prefix):
            _check_av1_start(view, int(offsets[i]), int(sizes[i]), prefix,
                             sync=i <= last_sync, single_frame=partial and i >= last_sync)

        _check_headers(view, selected, offsets, sizes, _AV1_PREFIX, check_sequence)
    else:
        _check_idr(view, entry, int(offsets[first]), int(sizes[first]))
