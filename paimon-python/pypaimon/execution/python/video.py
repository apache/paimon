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


import io
import weakref
from collections import OrderedDict
from contextlib import ExitStack

from pypaimon.common.uri_reader import FileUriReader
from pypaimon.table.row.blob import Blob, OffsetInputStream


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


def open_video(file_io, descriptor, cache):
    if cache is not None and cache._max_cached_video_files and descriptor.uri.endswith(".video"):
        import pyarrow.fs as pafs
        from pypaimon.execution.python.rest.rest_token_file_io import RESTTokenFileIO
        from pypaimon.execution.python.filesystem.pyarrow_file_io import PyArrowFileIO

        if type(file_io) is RESTTokenFileIO:
            file_io = file_io.file_io()
        # Arrow may raise ImportError for missing optional backends.
        if isinstance(file_io, PyArrowFileIO) and isinstance(
                file_io.filesystem, vars(pafs).get("S3FileSystem", ())):
            if cache._video_file_pool is None:
                cache._video_file_pool = _VideoFilePool(cache._max_cached_video_files)
            cursor = cache._video_file_pool.open(file_io, descriptor.uri)
            if cursor is not None:
                try:
                    return _PooledVideoInputStream(cursor, descriptor.offset, descriptor.length)
                except BaseException:
                    cursor.close()
                    raise
    return Blob.from_file(
        file_io, descriptor.uri, descriptor.offset, descriptor.length).new_input_stream()


def configure_clip_reads(view, file_io, descriptor):
    from pypaimon.common.file_io import FileIO, pread, supports_pread
    from pypaimon.execution.python.filesystem.caching_file_io import CachingInputStream
    from pypaimon.multimodal._video_clip_mp4 import VideoClipError

    if isinstance(file_io, FileIO):
        view.video_coalesce_limits = file_io._resolve_coalesce_limits
    source = view._wrapped
    # Avoid fetching the same block on concurrent cache misses.
    if descriptor.uri.startswith("oss://") and not isinstance(source, CachingInputStream) and supports_pread(source):
        def read_at(pos, size):
            if pos < 0 or size < 0 or pos + size > descriptor.length:
                raise VideoClipError("bad_byte_extent")
            return pread(source, size, descriptor.offset + pos)

        view.video_read_at = read_at
