################################################################################
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
################################################################################

"""Block-level local cache for Paimon files.

Provides a CachingFileIO wrapper that transparently caches remote file reads
at block granularity. If a cache directory is configured, disk cache is used;
otherwise an in-memory LRU cache is used. Files are classified by FileType and
only cacheable types in the whitelist are cached; others are read directly from
the delegate FileIO.
"""

import hashlib
import io
import os
import re
import threading
import uuid
import weakref
from collections import OrderedDict
from concurrent.futures import Future
from typing import Optional

from pypaimon.execution.python.common import table_options as py_options
from pypaimon.common.file_io import FileIO, supports_pread, pread
from pypaimon.execution.python.file_io import PythonFileIO
from pypaimon.execution.python.filesystem.priority_lru import (
    DEFAULT_HIGH_PRIORITY_POOL_RATIO,
    PriorityLru,
    is_high_priority_path,
    protected_limit,
    validate_high_priority_pool_ratio,
)
from pypaimon.execution.python.filesystem.shared_disk_cache import SharedLocalDiskCacheManager
from pypaimon.execution.python.utils.file_type import FileType


class _WorkerCacheRegistry:
    """Share active managers and retain a few after their task completes."""

    def __init__(self):
        self._lock = threading.Lock()
        self._active = weakref.WeakValueDictionary()
        self._recent = OrderedDict()
        self._pending = {}

    def _remember(self, key, manager):
        self._recent[key] = manager
        self._recent.move_to_end(key)
        if len(self._recent) > 8:
            self._recent.popitem(last=False)

    def restore(self, identity, cache_type, args):
        key = (os.getpid(), identity, cache_type, args)
        with self._lock:
            manager = self._active.get(key)
            if manager is not None:
                self._remember(key, manager)
                return manager
            pending = self._pending.get(key)
            create = pending is None
            if create:
                pending = Future()
                self._pending[key] = pending

        if not create:
            return pending.result()

        try:
            manager = cache_type(*args)
            manager._identity = identity
        except BaseException as error:
            with self._lock:
                del self._pending[key]
            pending.set_exception(error)
            raise

        with self._lock:
            self._active[key] = manager
            self._remember(key, manager)
            del self._pending[key]
        pending.set_result(manager)
        return manager


_WORKER_CACHE_REGISTRY = _WorkerCacheRegistry()


def _restore_cache_manager(identity, cache_type, args):
    return _WORKER_CACHE_REGISTRY.restore(identity, cache_type, args)


class LocalMemoryCacheManager:
    """Block-level in-memory cache with two-pool priority LRU eviction."""

    def __init__(self, max_size_bytes: int, block_size: int = 1 * 1024 * 1024,
                 high_priority_pool_ratio: float = DEFAULT_HIGH_PRIORITY_POOL_RATIO):
        ratio = validate_high_priority_pool_ratio(high_priority_pool_ratio)
        self._identity = uuid.uuid4().hex
        self._max_size_bytes = max_size_bytes
        self._block_size = block_size
        self._high_priority_pool_ratio = ratio
        self._lock = threading.Lock()
        self._current_size = 0
        self._cache = PriorityLru(protected_limit(max_size_bytes, ratio))
        self._file_size_cache: dict = {}

    def __reduce__(self):
        # Rebuild process-local state without serializing cached blocks or locks.
        return (_restore_cache_manager,
                (self._identity, type(self),
                 (self._max_size_bytes, self._block_size, self._high_priority_pool_ratio)))

    @property
    def block_size(self) -> int:
        return self._block_size

    def get_block(self, file_path: str, block_index: int) -> Optional[bytes]:
        key = (file_path, block_index)
        high_priority = is_high_priority_path(file_path)
        with self._lock:
            return self._cache.get(key, high_priority=high_priority)

    def put_block(self, file_path: str, block_index: int, data: bytes) -> None:
        key = (file_path, block_index)
        high_priority = is_high_priority_path(file_path)
        with self._lock:
            if key in self._cache:
                return
            self._current_size += len(data)
            self._cache.put(key, data, len(data), high_priority=high_priority)
            while (self._max_size_bytes < (2 ** 63 - 1)
                   and self._current_size > self._max_size_bytes
                   and self._cache):
                evicted = self._cache.pop_lru()
                if evicted is None:
                    break
                self._current_size -= evicted[2]

    def get_file_size(self, file_path: str) -> int:
        return self._file_size_cache.get(file_path, -1)

    def put_file_size(self, file_path: str, size: int) -> None:
        self._file_size_cache[file_path] = size

    def invalidate(self, file_path: str) -> None:
        with self._lock:
            keys = [key for key in self._cache.keys() if key[0] == file_path]
            for key in keys:
                removed = self._cache.pop(key)
                if removed is not None:
                    self._current_size -= removed[1]
            self._file_size_cache.pop(file_path, None)


class LocalDiskCacheManager:
    """Block-level local disk cache with two-pool priority LRU eviction."""

    def __init__(self, cache_dir: str, max_size_bytes: int,
                 block_size: int = 1 * 1024 * 1024,
                 high_priority_pool_ratio: float = DEFAULT_HIGH_PRIORITY_POOL_RATIO):
        ratio = validate_high_priority_pool_ratio(high_priority_pool_ratio)
        self._identity = uuid.uuid4().hex
        self._cache_dir = cache_dir
        self._max_size_bytes = max_size_bytes
        self._block_size = block_size
        self._high_priority_pool_ratio = ratio
        self._lock = threading.Lock()
        self._current_size = 0
        self._file_size_cache: dict = {}
        # Priority LRU index: cache_path -> (high_priority, size).
        self._entry_index = PriorityLru(protected_limit(max_size_bytes, ratio))
        os.makedirs(cache_dir, exist_ok=True)
        self._current_size = self._scan_and_populate_index()

    def __reduce__(self):
        return (_restore_cache_manager,
                (self._identity, type(self),
                 (self._cache_dir, self._max_size_bytes, self._block_size,
                  self._high_priority_pool_ratio)))

    @property
    def block_size(self) -> int:
        return self._block_size

    def _cache_path(self, file_path: str, block_index: int) -> str:
        h = hashlib.sha256(file_path.encode('utf-8')).hexdigest()
        # Keep a file prefix so invalidation also finds blocks cached before a restart.
        return os.path.join(self._cache_dir, h[:2], f"{h}-{self._block_size}-{block_index}")

    def get_block(self, file_path: str, block_index: int) -> Optional[bytes]:
        path = self._cache_path(file_path, block_index)
        high_priority = is_high_priority_path(file_path)
        with self._lock:
            if self._entry_index.get(path, high_priority=high_priority) is None:
                return None
        try:
            with open(path, 'rb') as f:
                return f.read()
        except (FileNotFoundError, OSError):
            with self._lock:
                removed = self._entry_index.pop(path)
                if removed is not None:
                    self._current_size -= removed[1]
            return None

    def put_block(self, file_path: str, block_index: int, data: bytes) -> None:
        path = self._cache_path(file_path, block_index)

        with self._lock:
            if path in self._entry_index:
                return

        sub_dir = os.path.dirname(path)
        os.makedirs(sub_dir, exist_ok=True)

        tmp_path = path + f".tmp.{os.getpid()}.{threading.get_ident()}"
        try:
            with open(tmp_path, 'wb') as f:
                f.write(data)
            os.rename(tmp_path, path)
        except Exception:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
            return

        high_priority = is_high_priority_path(file_path)
        need_evict = False
        with self._lock:
            # Another reader may have filled this block while we wrote the temporary file.
            previous = self._entry_index.put(
                path, high_priority, len(data), high_priority=high_priority)
            self._current_size += len(data) - (previous[1] if previous is not None else 0)
            need_evict = (self._max_size_bytes < (2 ** 63 - 1)
                          and self._current_size > self._max_size_bytes)
        if need_evict:
            self._evict()

    def _evict(self) -> None:
        to_delete = []
        with self._lock:
            if self._current_size <= self._max_size_bytes:
                return
            while self._entry_index and self._current_size > self._max_size_bytes:
                evicted = self._entry_index.pop_lru()
                if evicted is None:
                    break
                path, high_priority, size = evicted
                self._current_size -= size
                to_delete.append((path, high_priority, size))

        for path, high_priority, size in to_delete:
            try:
                os.unlink(path)
            except FileNotFoundError:
                # Another worker may have already evicted this block.
                pass
            except OSError:
                with self._lock:
                    previous = self._entry_index.put(
                        path, high_priority, size, high_priority=bool(high_priority))
                    self._current_size += size - (previous[1] if previous is not None else 0)

    def _scan_and_populate_index(self) -> int:
        total = 0
        # Native FileIO can share this directory. Its blocks, generations
        # and lock files belong to a separate eviction policy.
        for dirpath, dirs, filenames in os.walk(self._cache_dir):
            if dirpath == os.fspath(self._cache_dir):
                dirs[:] = [name for name in dirs if re.fullmatch('[0-9a-f]{2}', name)]
                continue
            dirs.clear()
            for fn in filenames:
                if not re.fullmatch('[0-9a-f]{64}-[0-9]+-[0-9]+', fn):
                    continue
                fp = os.path.join(dirpath, fn)
                try:
                    size = os.path.getsize(fp)
                    self._entry_index.put(fp, False, size, high_priority=False)
                    total += size
                except OSError:
                    pass
        return total

    def get_file_size(self, file_path: str) -> int:
        return self._file_size_cache.get(file_path, -1)

    def put_file_size(self, file_path: str, size: int) -> None:
        self._file_size_cache[file_path] = size

    def invalidate(self, file_path: str) -> None:
        h = hashlib.sha256(file_path.encode('utf-8')).hexdigest()
        directory = os.path.join(self._cache_dir, h[:2])
        with self._lock:
            try:
                names = os.listdir(directory)
            except FileNotFoundError:
                names = []
            for name in names:
                if not name.startswith(h + '-') or '.tmp.' in name:
                    continue
                path = os.path.join(directory, name)
                try:
                    os.unlink(path)
                except FileNotFoundError:
                    pass
                # Other errors must abort the caller before it replaces the source file.
                removed = self._entry_index.pop(path)
                if removed is not None:
                    self._current_size -= removed[1]
            self._file_size_cache.pop(file_path, None)


class CachingInputStream(io.RawIOBase):
    """Wraps a remote stream with block-level caching."""

    def __init__(self, file_io, file_path: str, cache, file_size=None):
        self._file_io = file_io
        self._stream = None
        self._file_path = file_path
        self._file_size = file_size if file_size is not None and file_size > 0 else -1
        self._cache = cache
        self._pos = 0
        self._io_lock = threading.Lock()
        self._open_lock = threading.Lock()
        self._remote_supports_pread = None

    def readable(self):
        return True

    def seekable(self):
        return True

    def readinto(self, buffer):
        view = memoryview(buffer).cast('B')
        data = self.read(len(view))
        view[:len(data)] = data
        return len(data)

    def _get_file_size(self) -> int:
        if self._file_size == -1:
            cached = self._cache.get_file_size(self._file_path)
            if cached >= 0:
                self._file_size = cached
            else:
                self._file_size = self._file_io.get_file_size(self._file_path)
                self._cache.put_file_size(self._file_path, self._file_size)
        return self._file_size

    def seek(self, offset, whence=0):
        if whence == 0:
            self._pos = max(0, offset)
        elif whence == 1:
            self._pos = max(0, self._pos + offset)
        elif whence == 2:
            self._pos = max(0, self._get_file_size() + offset)
        return self._pos

    def tell(self) -> int:
        return self._pos

    def read(self, size=-1) -> bytes:
        if size == -1 or size is None:
            size = self._get_file_size() - self._pos
        if size <= 0 or self._pos >= self._get_file_size():
            return b''

        position = self._pos
        end = min(position + size, self._get_file_size())
        result = self.read_at(end - position, position)
        self._pos = position + len(result)
        return result

    def read_at(self, nbytes: int, offset: int) -> bytes:
        """Position-based read. Does not change the cursor. Thread-safe."""
        if nbytes <= 0 or offset >= self._get_file_size():
            return b''

        end = min(offset + nbytes, self._get_file_size())
        block_size = self._cache.block_size

        first_block = offset // block_size
        last_block = (end - 1) // block_size

        parts = []
        for bi, block_data in self._read_blocks(first_block, last_block):
            block_start = bi * block_size
            start_in_block = max(offset - block_start, 0)
            end_in_block = min(end - block_start, len(block_data))
            parts.append(block_data[start_in_block:end_in_block])

        return b''.join(parts)

    def _read_blocks(self, first: int, last: int):
        block_size = self._cache.block_size
        # Bound temporary buffers; a larger individual block remains unchanged.
        batch_size = max(1, min(32, (8 * 1024 * 1024) // block_size))
        for batch_start in range(first, last + 1, batch_size):
            batch_end = min(batch_start + batch_size, last + 1)
            blocks = [self._cache.get_block(self._file_path, bi)
                      for bi in range(batch_start, batch_end)]
            i = 0
            while i < len(blocks):
                if blocks[i] is not None:
                    yield batch_start + i, blocks[i]
                    i += 1
                    continue
                begin = i
                while i < len(blocks) and blocks[i] is None:
                    i += 1
                offset = (batch_start + begin) * block_size
                end = min((batch_start + i) * block_size, self._get_file_size())
                data = self._read_remote(offset, end - offset)
                if len(data) > end - offset:
                    raise OSError("Cache range read exceeded request")
                complete = len(data) == end - offset
                for j in range(begin, i):
                    lo = (j - begin) * block_size
                    block = data[lo:lo + block_size]
                    if not block:
                        break
                    if complete:
                        self._cache.put_block(self._file_path, batch_start + j, block)
                    yield batch_start + j, block
                if not complete:
                    return

    def _read_remote(self, offset: int, size: int) -> bytes:
        stream = self._get_remote_stream()
        if self._remote_supports_pread is None:
            self._remote_supports_pread = supports_pread(stream)
        if self._remote_supports_pread:
            return pread(stream, size, offset)
        with self._io_lock:
            stream.seek(offset)
            return self._read_fully(stream, size)

    def _read_fully(self, stream, size: int) -> bytes:
        buf = bytearray()
        remaining = size
        while remaining > 0:
            chunk = stream.read(remaining)
            if not chunk:
                break
            buf.extend(chunk)
            remaining -= len(chunk)
        return bytes(buf)

    def _get_remote_stream(self):
        # read_at is documented as thread-safe, so concurrent misses must not
        # each open their own stream: only the first one is retained and the
        # rest would leak. Kept separate from _io_lock, which serializes seek
        # and read on an already open stream.
        if self._stream is None:
            with self._open_lock:
                if self._stream is None:
                    self._stream = self._file_io.new_input_stream(self._file_path)
        return self._stream

    def close(self):
        if self._stream is not None:
            self._stream.close()
            self._stream = None
        super().close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False


class CachingFileIO(PythonFileIO):
    """FileIO wrapper that caches reads at block granularity.

    Only file types in the whitelist are cached. Others are read directly
    from the delegate. Cache managers are restored process-locally when unpickled.
    """

    def __init__(self, delegate: FileIO, cache, whitelist=None):
        self._delegate = delegate
        self._cache = cache
        self._resolved = {}
        if whitelist is None:
            self._whitelist = {FileType.META, FileType.GLOBAL_INDEX}
        else:
            self._whitelist = whitelist

    def __getstate__(self):
        # Python 3.10 otherwise finds the delegate's hook through __getattr__.
        state = self.__dict__.copy()
        state.pop('_resolved', None)
        return state

    def __setstate__(self, state):
        self.__dict__.update(state)
        self._resolved = {}

    # Fallback caps when local-cache.max-size is unset (memory shares the heap).
    _DEFAULT_MEMORY_CACHE_MAX_SIZE = 256 * 1024 * 1024
    _DEFAULT_DISK_CACHE_MAX_SIZE = 10 * 1024 * 1024 * 1024

    @staticmethod
    def create_cache_manager(options):
        """Creates a cache manager from options, or returns None if caching is not enabled."""
        from pypaimon.common.options.core_options import CoreOptions
        opts = CoreOptions(options)
        if not opts.get(py_options.LOCAL_CACHE_ENABLED):
            return None
        cache_dir = opts.get(py_options.LOCAL_CACHE_DIR)
        max_size_opt = opts.get(py_options.LOCAL_CACHE_MAX_SIZE)
        block_size = opts.get(py_options.LOCAL_CACHE_BLOCK_SIZE).get_bytes()
        ratio = validate_high_priority_pool_ratio(
            opts.get(py_options.LOCAL_CACHE_HIGH_PRIORITY_POOL_RATIO))
        if opts.get(py_options.LOCAL_CACHE_SHARED):
            if cache_dir is None:
                raise ValueError("Shared local cache requires local-cache.dir")
            if max_size_opt is None:
                raise ValueError("Shared local cache requires local-cache.max-size")
            return SharedLocalDiskCacheManager(
                cache_dir, max_size_opt.get_bytes(), block_size, ratio)
        if cache_dir is not None:
            max_size = (max_size_opt.get_bytes() if max_size_opt is not None
                        else CachingFileIO._DEFAULT_DISK_CACHE_MAX_SIZE)
            return LocalDiskCacheManager(cache_dir, max_size, block_size, ratio)
        else:
            max_size = (max_size_opt.get_bytes() if max_size_opt is not None
                        else CachingFileIO._DEFAULT_MEMORY_CACHE_MAX_SIZE)
            return LocalMemoryCacheManager(max_size, block_size, ratio)

    @staticmethod
    def wrap_with_caching_if_needed(file_io, options, cache=None):
        """Wraps the given FileIO with caching if local cache is enabled.

        Args:
            file_io: the FileIO to potentially wrap
            options: an Options object containing cache configuration
            cache: the cache manager instance (managed by the caller)

        Returns:
            a CachingFileIO if caching is enabled and configured, otherwise the original FileIO
        """
        if isinstance(file_io, CachingFileIO):
            return file_io
        if cache is None:
            return file_io
        from pypaimon.common.options.core_options import CoreOptions
        opts = CoreOptions(options)
        whitelist = FileType.parse_whitelist(opts.get(py_options.LOCAL_CACHE_WHITELIST))
        if not whitelist:
            return file_io
        return CachingFileIO(file_io, cache, whitelist)

    @property
    def properties(self):
        return self._delegate.properties

    def _resolve_for_path(self, path: str):
        from pypaimon.execution.python.filesystem.resolving_file_io import ResolvingFileIO
        if not isinstance(self._delegate, ResolvingFileIO):
            return self
        delegate = self._delegate._get_fileio(path)
        if not self._is_cacheable(path):
            return delegate
        # The PyArrow metadata and row-group caches key on the wrapper's identity.
        if delegate not in self._resolved:
            self._resolved.setdefault(delegate, CachingFileIO(delegate, self._cache, self._whitelist))
        return self._resolved[delegate]

    def _is_cacheable(self, path: str):
        file_type = FileType.classify(path)
        return (self._cache is not None
                and file_type in self._whitelist
                and not FileType.is_mutable(path))

    def new_input_stream(self, path: str):
        return self._new_input_stream_with_known_size(path, None)

    def _new_input_stream_with_known_size(self, path: str, file_size):
        if not self._is_cacheable(path):
            return self._delegate.new_input_stream(path)
        return CachingInputStream(self._delegate, path, self._cache, file_size)

    def new_output_stream(self, path: str):
        return self._delegate.new_output_stream(path)

    def invalidate_cache(self, paths) -> None:
        """Discard cached blocks and sizes before a non-concurrent metadata replacement."""
        if self._cache is not None:
            if hasattr(self._cache, "invalidate_paths"):
                self._cache.invalidate_paths(paths)
            else:
                for path in paths:
                    self._cache.invalidate(path)

    def get_file_status(self, path: str):
        return self._delegate.get_file_status(path)

    def list_status(self, path: str):
        return self._delegate.list_status(path)

    def exists(self, path: str) -> bool:
        return self._delegate.exists(path)

    def delete(self, path: str, recursive: bool = False) -> bool:
        return self._delegate.delete(path, recursive)

    def mkdirs(self, path: str) -> bool:
        return self._delegate.mkdirs(path)

    def rename(self, src: str, dst: str) -> bool:
        return self._delegate.rename(src, dst)

    def get_file_size(self, path: str) -> int:
        return self._delegate.get_file_size(path)

    def is_dir(self, path: str) -> bool:
        return self._delegate.is_dir(path)

    # FileIO base has raising / no-op defaults that block __getattr__ — forward explicitly.
    def to_filesystem_path(self, path: str) -> str:
        return self._delegate.to_filesystem_path(path)

    def try_to_write_atomic(self, *args, **kwargs):
        return self._delegate.try_to_write_atomic(*args, **kwargs)

    def create_blob_presigned_url(self, *args, **kwargs):
        return self._delegate.create_blob_presigned_url(*args, **kwargs)

    def create_temporary_presigned_blob(self, *args, **kwargs):
        return self._delegate.create_temporary_presigned_blob(*args, **kwargs)

    def write_parquet(self, *args, **kwargs):
        return self._delegate.write_parquet(*args, **kwargs)

    def write_orc(self, *args, **kwargs):
        return self._delegate.write_orc(*args, **kwargs)

    def write_avro(self, *args, **kwargs):
        return self._delegate.write_avro(*args, **kwargs)

    def write_mosaic(self, *args, **kwargs):
        return self._delegate.write_mosaic(*args, **kwargs)

    def __getattr__(self, name):
        delegate = self.__dict__.get('_delegate')
        if delegate is None:
            raise AttributeError(name)
        return getattr(delegate, name)

    def close(self):
        self._resolved.clear()
        self._delegate.close()


def _open_input_stream_with_known_size(file_io, path, file_size):
    if isinstance(file_io, CachingFileIO) and file_size is not None and file_size > 0:
        return file_io._new_input_stream_with_known_size(path, file_size)
    return file_io.new_input_stream(path)
