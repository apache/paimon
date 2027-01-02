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

"""Python range scheduling and file format conversions."""

import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional
from urllib.parse import urlparse

import pyarrow
from packaging.version import parse

from pypaimon.common.file_io import (
    FileIO, _COALESCE_VIEW_MAX_RETAINED_AMPLIFICATION, _coalesce_ranges, create_temp_path, pread, supports_pread)
from pypaimon.common.options import Options
from pypaimon.execution.python.common.options import FileIOOptions

_LOG = logging.getLogger(__name__)
_RANGE_REQUEST_WEIGHT = 1 << 20


def _pyarrow_lt_7():
    return parse(pyarrow.__version__) < parse("7.0.0")


def _read_ranges_coalesced(file_io, ranges, parallelism, max_gap, max_span, lane_limit,
                           max_retained_amplification, return_views, session=None, destination=None):
    from concurrent.futures import ThreadPoolExecutor

    # Threads write disjoint results[idx]; safe under the GIL (no list resize).
    results = [None] * len(ranges)
    coalescible, singletons = [], []
    for index, value in enumerate(ranges):
        # None path/offset/length => null blob, leave result None.
        if (value is None or value[0] is None
                or value[1] is None or value[2] is None):
            continue
        path, offset, length = value
        if length < 0:  # unknown length => read to EOF, never coalesced
            singletons.append((index, path, offset, length))
        else:
            coalescible.append((index, path, offset, length))

    if session is not None and session.auto_oss and min(parallelism, lane_limit) > 1:
        if (not file_io.properties.contains(FileIOOptions.READ_COALESCE_MAX_BLOCK)
                and len(coalescible) > 1 and sum(item[3] for item in coalescible) <= max_span):
            # Keep small adjacent batches parallel. The coalescer never
            # splits an individual payload, even when it exceeds this cap.
            max_span = min(max_span, 1 << 20)

    spans = _coalesce_ranges(coalescible, max_gap, max_span)
    tasks_by_path = {}
    for span in spans:
        tasks_by_path.setdefault(span[0], []).append(("span", span))
    for singleton in singletons:
        tasks_by_path.setdefault(singleton[1], []).append(
            ("one", singleton))
    task_count = sum(len(path_tasks)
                     for path_tasks in tasks_by_path.values())
    if task_count == 0:
        return results

    workers = max(1, min(parallelism, task_count))
    if session is not None and session.auto_oss:
        if not file_io.properties.contains(FileIOOptions.READ_COALESCE_MAX_LANES_PER_PATH):
            # Let the weighted scheduler give a hot object unused lanes
            # without increasing the total number of workers.
            lane_limit = min(workers, session.capacity)

    def _task_weight(task):
        kind, payload = task
        length = payload[2] if kind == "span" else payload[3]
        return _RANGE_REQUEST_WEIGHT + max(0, length)

    lanes = [[] for _ in range(workers)]
    lane_loads = [0] * workers
    path_task_groups = list(tasks_by_path.values())
    path_loads = [
        sum(_task_weight(task) for task in path_tasks)
        for path_tasks in path_task_groups
    ]
    total_load = sum(path_loads)
    path_capacities = [
        min(len(path_tasks), lane_limit)
        for path_tasks in path_task_groups
    ]
    path_lane_counts = [
        min(
            capacity,
            max(
                1,
                (workers * path_load + total_load - 1) // total_load,
            ),
        )
        for path_load, capacity in zip(path_loads, path_capacities)
    ]
    remaining_lanes = max(
        0,
        min(workers, sum(path_capacities)) - sum(path_lane_counts),
    )
    for _ in range(remaining_lanes):
        candidates = [
            index for index in range(len(path_task_groups))
            if path_lane_counts[index] < path_capacities[index]
        ]
        if not candidates:
            break
        index = max(
            candidates,
            key=lambda value: (
                path_loads[value] / path_lane_counts[value]
            ),
        )
        path_lane_counts[index] += 1

    for path_tasks, path_lanes in zip(
            path_task_groups, path_lane_counts):
        selected = sorted(
            range(workers), key=lane_loads.__getitem__)[:path_lanes]
        for task in sorted(path_tasks, key=_task_weight, reverse=True):
            lane = min(selected, key=lane_loads.__getitem__)
            lanes[lane].append(task)
            lane_loads[lane] += _task_weight(task)
    lanes = [lane for lane in lanes if lane]

    class _RangeLane:
        def __init__(self, file_io):
            self._file_io = file_io
            self._path = None
            self._stream = None
            self._close_error = None

        def _close_current(self, reusable=True):
            stream, path = self._stream, self._path
            self._stream = None
            self._path = None
            if stream is None:
                return None
            try:
                if reusable and session is not None:
                    session.release(path, stream)
                else:
                    stream.close()
            except BaseException as error:
                if self._close_error is None:
                    self._close_error = error
                return error
            return None

        def _stream_for(self, path):
            if self._stream is not None and self._path == path:
                return self._stream
            close_error = self._close_current()
            if close_error is not None:
                raise close_error
            self._stream = (session.acquire(self._file_io, path) if session is not None
                            else self._file_io.new_input_stream(path))
            self._path = path
            return self._stream

        def read(self, path, offset, length):
            try:
                stream = self._stream_for(path)
                if length >= 0 and supports_pread(stream):
                    return pread(stream, length, offset)
                stream.seek(offset)
                return (stream.read() if length < 0
                        else stream.read(length))
            except Exception as read_error:
                self._close_current(reusable=False)
                if self._close_error is not None:
                    raise read_error
                return self._file_io.read_file_range(
                    path, offset, length)

        def read_fully(self, path, offset, length):
            chunk = self.read(path, offset, length)
            if len(chunk) == length:
                return chunk

            # A short read can end in a gap or in the middle of a BLOB.
            # Complete the span before slicing any of its members.
            buf = bytearray()
            while chunk:
                buf.extend(chunk)
                if len(buf) >= length:
                    return bytes(buf)
                chunk = self.read(path, offset + len(buf), length - len(buf))
            raise IOError(f"Unexpected EOF reading {length} bytes at offset {offset}, got {len(buf)}")

        def close(self, reusable):
            self._close_current(reusable)
            if self._close_error is not None:
                raise self._close_error

    def _run_task(reader, task):
        kind, payload = task
        if kind == "span":
            path, span_off, span_len, members = payload
            buf = reader.read_fully(path, span_off, span_len)
            if destination is not None:
                # Each input position owns a disjoint slice, even for duplicate ranges.
                data, offsets = destination
                source = memoryview(buf).cast('B')
                for idx, off, length in members:
                    start = off - span_off
                    data[offsets[idx]:offsets[idx + 1]] = source[start:start + length]
                return
            if return_views:
                buf = memoryview(buf)
                useful = sum(length for _, _, length in members)
                share_buffer = (
                    max_retained_amplification <= 0
                    or span_len <= useful * max_retained_amplification
                )
            for idx, off, length in members:
                start = off - span_off
                value = buf[start:start + length]
                if return_views and not share_buffer:
                    value = memoryview(bytes(value))
                results[idx] = value
        else:
            idx, path, offset, length = payload
            result = reader.read(path, offset, length)
            results[idx] = (
                memoryview(result) if return_views else result)

    def _run_lane(lane):
        reader = _RangeLane(file_io)
        read_error = None
        try:
            for task in lane:
                _run_task(reader, task)
        except BaseException as error:
            read_error = error
        close_error = None
        try:
            reader.close(reusable=read_error is None)
        except BaseException as error:
            close_error = error
        return read_error, close_error

    if len(lanes) == 1:
        outcomes = [_run_lane(lanes[0])]
    elif session is not None:
        outcomes = list(session.executor.map(_run_lane, lanes))
    else:
        with ThreadPoolExecutor(len(lanes)) as pool:
            outcomes = list(pool.map(_run_lane, lanes))
    read_error = next(
        (error for error, _ in outcomes if error is not None), None)
    close_error = next(
        (error for _, error in outcomes if error is not None), None)
    if read_error is not None:
        if close_error is not None:
            _LOG.warning(
                "Failed to close a range input stream",
                exc_info=(type(close_error), close_error,
                          close_error.__traceback__),
            )
        raise read_error
    if close_error is not None:
        raise close_error
    return results


def _cast_time_columns_for_orc(data):
    """Cast time32 columns to int32 before writing ORC.

    PyArrow's ORC writer does not support time types.
    """
    has_time = any(pyarrow.types.is_time(f.type) for f in data.schema)
    if not has_time:
        return data
    columns = []
    for i, field in enumerate(data.schema):
        col = data.column(i)
        if pyarrow.types.is_time(field.type):
            if not pyarrow.types.is_time32(field.type) \
                    or field.type != pyarrow.time32('ms'):
                raise ValueError(
                    "Column '{}' has type {} which cannot be safely cast to int32 "
                    "for ORC writing. Use time32('ms') instead."
                    .format(field.name, field.type)
                )
            col = col.cast(pyarrow.int32())
        columns.append(col)
    orc_schema = pyarrow.schema([
        pyarrow.field(f.name, pyarrow.int32(), f.nullable) if pyarrow.types.is_time(f.type)
        else f
        for f in data.schema
    ])
    return pyarrow.table(columns, schema=orc_schema)


def normalize_naive_datetimes(value):
    """Recursively attach UTC to naive datetimes, including ones nested inside
    ROW (dict) and ARRAY/MAP (list/tuple) values.

    fastavro converts a naive datetime using the host timezone, which corrupts
    the stored instant on a non-UTC host; Paimon timestamps are UTC-based. The
    Avro ``write_avro`` paths must normalize nested timestamps, not just
    top-level column values, so a naive datetime inside a struct or list is not
    written shifted by the host offset.
    """
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value
    if isinstance(value, dict):
        return {key: normalize_naive_datetimes(val) for key, val in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(normalize_naive_datetimes(val) for val in value)
    return value


class PythonFileIO(FileIO):
    """FileIO defaults for Python storage, range scheduling and format writers."""

    @staticmethod
    def parse_location(location: str):
        uri = urlparse(location)
        if not uri.scheme:
            return "file", uri.netloc, os.path.abspath(location)
        elif uri.scheme in ("hdfs", "viewfs"):
            return uri.scheme, uri.netloc, uri.path
        else:
            return uri.scheme, uri.netloc, f"{uri.netloc}{uri.path}"

    def _read_arrow_ranges(self, ranges, parallelism):
        items = [None if row is None else (row["file"], row["offset"], row["length"])
                 for row in ranges.to_pylist()]
        return pyarrow.array(self.read_ranges_coalesced_views(items, parallelism), type=pyarrow.binary())

    def read_ranges_coalesced(self, ranges, parallelism, *, _session=None):
        """Read ``ranges`` (each ``None`` or ``(path, offset, length)``), returning
        bytes in the same order. Same-file nearby ranges are merged into one read
        to cut round trips, then sliced. Each worker lane reuses one exclusive
        stream for consecutive spans of the same path. Known-length ranges
        must be read in full. Negative length (read to EOF) is read on its
        own, never merged.

        A failed read propagates and aborts the whole batch (unlike a per-row
        ``file.open()`` loop that fails one row at a time).
        """
        max_gap, max_span, lane_limit = self._resolve_coalesce_limits()
        if _session is not None and _session.auto_oss:
            if not self.properties.contains(FileIOOptions.READ_COALESCE_MAX_GAP):
                # Avoid fetching large gaps between sparse, small payloads.
                sizes = [r[2] for r in ranges if r is not None and None not in r and r[2] > 0]
                if sizes:
                    max_gap = min(max_gap, sum(sizes) // len(sizes))
        return _read_ranges_coalesced(
            self, ranges, parallelism, max_gap, max_span, lane_limit,
            max_retained_amplification=0, return_views=False, session=_session)

    def read_ranges_coalesced_views(self, ranges, parallelism, *,
                                    max_retained_amplification=_COALESCE_VIEW_MAX_RETAINED_AMPLIFICATION):
        """Read coalesced ranges as zero-copy ``memoryview`` slices.

        Member ranges from the same merged span share the span's backing buffer
        instead of allocating one ``bytes`` object per member. Callers must
        accept the Python buffer protocol. Use :meth:`read_ranges_coalesced`
        when concrete ``bytes`` results are required. Each view keeps its backing
        buffer alive. Sparse spans use independent views so they do not retain
        excessive gap bytes; set ``max_retained_amplification`` to a non-positive
        value to always share the merged buffer.
        """
        max_gap, max_span, lane_limit = self._resolve_coalesce_limits()
        return _read_ranges_coalesced(
            self, ranges, parallelism, max_gap, max_span, lane_limit, max_retained_amplification,
            return_views=True)

    def _resolve_coalesce_limits(self):
        properties = getattr(self, "properties", None)
        if not isinstance(properties, Options):
            properties = Options({})
        lane_limit = properties.get(FileIOOptions.READ_COALESCE_MAX_LANES_PER_PATH)
        if lane_limit < 1:
            raise ValueError("file-io.read-coalesce.max-lanes-per-path must be positive")
        return (
            properties.get(FileIOOptions.READ_COALESCE_MAX_GAP).get_bytes(),
            properties.get(FileIOOptions.READ_COALESCE_MAX_BLOCK).get_bytes(),
            lane_limit,
        )

    def _open_blob(self, descriptor, table_root=None):
        from pypaimon.multimodal.blob_store import _resolve_blob_ref
        return _resolve_blob_ref(self, table_root, descriptor).new_input_stream()

    def _open_video(self, descriptor, cache=None):
        from pypaimon.execution.python.video import open_video
        return open_video(self, descriptor, cache)

    @staticmethod
    def _blob_codec():
        from pypaimon.execution.python.read import blob_batch
        return blob_batch

    def _read_blob_batch(self, arrays, parallelism, **kwargs):
        return self._blob_codec().read_batch(self, arrays, parallelism, **kwargs)

    def read_blobs_concurrent(self, blobs, parallelism, *, _session=None):
        """Read a list of Blobs concurrently, coalescing same-file ranged reads.

        Exact ``BlobRef`` values (not subclasses) with a file-backed UriReader
        are coalesced through that FileIO so table-scoped credentials are
        preserved. Subclasses may override ``new_input_stream()`` and must not
        be bypassed. Other readers (for example HTTP) read through the Blob.
        """
        from concurrent.futures import ThreadPoolExecutor

        from pypaimon.common.uri_reader import FileUriReader
        from pypaimon.table.row.blob import BlobData, BlobRef

        results: List[Optional[bytes]] = [None] * len(blobs)
        file_groups = {}
        other_blobs = []
        for index, blob in enumerate(blobs):
            if blob is None:
                continue
            if isinstance(blob, BlobData):
                results[index] = blob.to_data()
            elif type(blob) is BlobRef and isinstance(
                    blob.uri_reader, FileUriReader):
                descriptor = blob.to_descriptor()
                source_file_io = blob.uri_reader.file_io
                group = file_groups.setdefault(
                    id(source_file_io), (source_file_io, []))[1]
                group.append((index, (
                    descriptor.uri, descriptor.offset, descriptor.length)))
            else:
                other_blobs.append((index, blob))

        for source_file_io, indexed_ranges in file_groups.values():
            ranges = [value for _, value in indexed_ranges]
            read_ranges = source_file_io.read_ranges_coalesced
            if (_session is not None and source_file_io is self
                    and getattr(read_ranges, '__func__', None) is PythonFileIO.read_ranges_coalesced):
                values = read_ranges(ranges, parallelism, _session=_session)
            else:
                values = read_ranges(ranges, parallelism)
            for (index, _), value in zip(indexed_ranges, values):
                results[index] = value

        if other_blobs:
            workers = max(1, min(parallelism, len(other_blobs)))

            def _read_blob(indexed_blob):
                return indexed_blob[1].to_data()

            with ThreadPoolExecutor(workers) as pool:
                values = pool.map(_read_blob, other_blobs)
                for (index, _), value in zip(other_blobs, values):
                    results[index] = value
        return results

    def try_to_write_atomic(self, path: str, content: str) -> bool:
        if self.exists(path):
            if self.is_dir(path):
                return False

        temp_path = create_temp_path(path)
        success = False
        try:
            self.write_file(temp_path, content, False)
            success = self.rename(temp_path, path)
        finally:
            if not success:
                self.delete_quietly(temp_path)
        return success

    def copy_file(self, source_path: str, target_path: str, overwrite: bool = False):
        if not overwrite and self.exists(target_path):
            raise FileExistsError(f"Target file {target_path} already exists and overwrite=False")

        target_str = self.to_filesystem_path(target_path)
        target_parent = Path(target_str).parent

        if str(target_parent) and not self.exists(str(target_parent)):
            self.mkdirs(str(target_parent))

        with self.new_input_stream(source_path) as input_stream:
            with self.new_output_stream(target_path) as output_stream:
                output_stream.write(input_stream.read())

    def _arrow_output_stream(self, path):
        return self.new_output_stream(path)

    def write_parquet(self, path: str, data: pyarrow.Table, compression: str = 'zstd',
                      zstd_level: int = 1, **kwargs):
        try:
            import pyarrow.parquet as pq
            if compression.lower() == 'zstd':
                kwargs['compression_level'] = zstd_level
            with self._arrow_output_stream(path) as stream:
                pq.write_table(data, stream, compression=compression, **kwargs)
        except Exception as e:
            self.delete_quietly(path)
            raise RuntimeError(f"Failed to write Parquet file {path}: {e}") from e

    def write_orc(self, path: str, data: pyarrow.Table, compression: str = 'zstd',
                  zstd_level: int = 1, **kwargs):
        try:
            import pyarrow.orc as orc
            data = _cast_time_columns_for_orc(data)
            # PyArrow 6 does not accept an ORC compression argument.
            if not _pyarrow_lt_7():
                kwargs['compression'] = compression
            with self._arrow_output_stream(path) as stream:
                orc.write_table(data, stream, **kwargs)
        except Exception as e:
            self.delete_quietly(path)
            raise RuntimeError(f"Failed to write ORC file {path}: {e}") from e

    def write_avro(self, path: str, data: pyarrow.Table, avro_schema=None,
                   compression: str = 'zstd', zstd_level: int = 1, **kwargs):
        import fastavro
        from pypaimon.execution.python.schema.avro import contains_map, to_avro_schema, to_avro_value
        if avro_schema is None:
            avro_schema = to_avro_schema(data.schema)

        codec = compression.lower()
        codecs = ('bzip2', 'deflate', 'null', 'snappy', 'xz', 'zstandard', 'zstd')
        if codec not in codecs:
            raise ValueError(
                f"Unsupported compression '{compression}' for Avro format. "
                f"Supported compressions: {', '.join(codecs)}.")
        if codec in ('zstd', 'zstandard'):
            codec = 'zstandard'
            kwargs['codec_compression_level'] = zstd_level

        columns = data.to_pydict()
        for field in data.schema:
            if contains_map(field.type):
                columns[field.name] = [to_avro_value(value, field.type) for value in columns[field.name]]
        records = ({name: normalize_naive_datetimes(values[i]) for name, values in columns.items()}
                   for i in range(data.num_rows))
        with self.new_output_stream(path) as stream:
            fastavro.writer(stream, avro_schema, records, codec=codec, **kwargs)

    def write_mosaic(self, path: str, data: pyarrow.Table, **kwargs):
        try:
            import mosaic
            with self.new_output_stream(path) as stream:
                mosaic.write_table(data, stream, options=kwargs.get("options"))
        except Exception as e:
            self.delete_quietly(path)
            raise RuntimeError(f"Failed to write Mosaic file {path}: {e}") from e
