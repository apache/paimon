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

"""Cross-process shared local disk block cache for pure-Python FileIO."""

import errno
import hashlib
import os
import re
import stat
import struct
import threading
import time
import uuid
import zlib
from typing import Iterable, List, Optional, Tuple

if os.name == "posix":
    import fcntl
else:
    import msvcrt

from pypaimon.execution.python.filesystem.priority_lru import (
    DEFAULT_HIGH_PRIORITY_POOL_RATIO,
    PriorityLru,
    is_high_priority_path,
    protected_limit,
    validate_high_priority_pool_ratio,
)


SHARED_CACHE_SUBDIR = "paimon-py-shared-local-cache-v1"
MAGIC = b"PAIMONPC"
FORMAT_VERSION = 1
_FLAG_HIGH_PRIORITY = 0x01
_HEADER_STRUCT = struct.Struct(">8sBBI")
_HEADER_PREFIX_STRUCT = struct.Struct(">8sBB")
HEADER_SIZE = _HEADER_STRUCT.size
_HEADER_PREFIX_SIZE = _HEADER_PREFIX_STRUCT.size

_LOCK_TIMEOUT_SECONDS = 2.0
_LOCK_POLL_INTERVAL_SECONDS = 0.005
_TOUCH_INTERVAL_SECONDS = 10.0
_STAGING_CONCURRENCY = 8

_SHARD_RE = re.compile(r"^[0-9a-f]{2}$")
_BLOCK_RE = re.compile(r"^[0-9a-f]{64}$")
_DIGITS_RE = re.compile(r"^[0-9]+$")

_O_BINARY = getattr(os, "O_BINARY", 0)
_O_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)


def _encode_block(payload: bytes, high_priority: bool = False) -> bytes:
    flags = _FLAG_HIGH_PRIORITY if high_priority else 0
    crc = zlib.crc32(payload) & 0xFFFFFFFF
    return _HEADER_STRUCT.pack(MAGIC, FORMAT_VERSION, flags, crc) + payload


def _decode_block(raw: bytes) -> Optional[bytes]:
    if len(raw) < HEADER_SIZE:
        return None
    magic, version, flags, expected_crc = _HEADER_STRUCT.unpack_from(raw, 0)
    if (magic != MAGIC or version != FORMAT_VERSION
            or (flags & ~_FLAG_HIGH_PRIORITY) != 0):
        return None
    payload = raw[HEADER_SIZE:]
    if (zlib.crc32(payload) & 0xFFFFFFFF) != expected_crc:
        return None
    return payload


def _read_block_high_priority(path: str) -> bool:
    flags = os.O_RDONLY | _O_BINARY | _O_NOFOLLOW
    try:
        fd = os.open(path, flags)
    except OSError:
        return False
    try:
        prefix = os.read(fd, _HEADER_PREFIX_SIZE)
    except OSError:
        return False
    finally:
        os.close(fd)
    if len(prefix) != _HEADER_PREFIX_SIZE:
        return False
    magic, version, header_flags = _HEADER_PREFIX_STRUCT.unpack(prefix)
    if (magic != MAGIC or version != FORMAT_VERSION
            or (header_flags & ~_FLAG_HIGH_PRIORITY) != 0):
        return False
    return bool(header_flags & _FLAG_HIGH_PRIORITY)


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    written = 0
    while written < len(view):
        count = os.write(fd, view[written:])
        if count <= 0:
            raise OSError("Short write to shared cache file")
        written += count


def _read_all(fd: int) -> bytes:
    chunks: List[bytes] = []
    while True:
        chunk = os.read(fd, 65536)
        if not chunk:
            break
        chunks.append(chunk)
    return b"".join(chunks)


def _write_atomic(path: str, data: bytes) -> None:
    tmp_path = path + ".tmp"
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | _O_BINARY | _O_NOFOLLOW
    fd = os.open(tmp_path, flags, 0o600)
    try:
        _write_all(fd, data)
    except BaseException:
        os.close(fd)
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise
    os.close(fd)
    os.replace(tmp_path, path)


def _read_text_file(path: str) -> Optional[str]:
    flags = os.O_RDONLY | _O_BINARY | _O_NOFOLLOW
    try:
        fd = os.open(path, flags)
    except OSError:
        return None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            return None
        raw = os.read(fd, 128)
    except OSError:
        return None
    finally:
        os.close(fd)
    try:
        return raw.decode("ascii").strip()
    except UnicodeDecodeError:
        return None


def _read_non_negative_int(path: str) -> Optional[int]:
    text = _read_text_file(path)
    if text is None or not _DIGITS_RE.match(text):
        return None
    return int(text)


def _is_valid_uuid(value: Optional[str]) -> bool:
    if not value:
        return False
    try:
        return str(uuid.UUID(value)) == value
    except ValueError:
        return False


def _safe_file_size(path: str) -> int:
    try:
        st = os.lstat(path)
    except OSError:
        return 0
    if not stat.S_ISREG(st.st_mode):
        return 0
    return st.st_size


def _ensure_private_dir(path: str) -> None:
    try:
        os.mkdir(path, 0o700)
    except FileExistsError:
        pass
    st = os.lstat(path)
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        raise ValueError(f"Shared cache path must be a non-symlink directory: {path}")
    if os.name == "posix" and (stat.S_IMODE(st.st_mode) & 0o077):
        os.chmod(path, 0o700)


def _try_flock_ex(fd: int) -> bool:
    if os.name == "posix":
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except BlockingIOError:
            return False
        except OSError as exc:
            if exc.errno in (errno.EACCES, errno.EAGAIN):
                return False
            raise
    else:
        try:
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            return True
        except OSError as exc:
            if exc.errno in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                return False
            raise


def _unlock_fd(fd: int) -> None:
    if os.name == "posix":
        fcntl.flock(fd, fcntl.LOCK_UN)
    else:
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)


class _FileLock:
    """Exclusive cross-process lock backed by an open file descriptor."""

    def __init__(self, fd: int):
        self.fd = fd
        self._closed = False

    @classmethod
    def acquire(cls, path: str, timeout: Optional[float] = None) -> Optional["_FileLock"]:
        flags = os.O_CREAT | os.O_RDWR | _O_BINARY | _O_NOFOLLOW
        fd = os.open(path, flags, 0o600)
        try:
            if timeout is None:
                if os.name == "posix":
                    fcntl.flock(fd, fcntl.LOCK_EX)
                    return cls(fd)
                while not _try_flock_ex(fd):
                    time.sleep(_LOCK_POLL_INTERVAL_SECONDS)
                return cls(fd)

            deadline = time.monotonic() + timeout
            while True:
                if _try_flock_ex(fd):
                    return cls(fd)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    os.close(fd)
                    return None
                time.sleep(min(_LOCK_POLL_INTERVAL_SECONDS, remaining))
        except BaseException:
            os.close(fd)
            raise

    @classmethod
    def try_lock_fd(cls, fd: int) -> Optional["_FileLock"]:
        if _try_flock_ex(fd):
            return cls(fd)
        return None

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            _unlock_fd(self.fd)
        except OSError:
            pass
        finally:
            os.close(self.fd)

    def __enter__(self) -> "_FileLock":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        self.close()
        return False


class SharedLocalDiskCacheManager:
    """Cross-process shared local disk block cache with fail-open reads and writes.

    All state lives on disk under ``<cache_dir>/paimon-py-shared-local-cache-v1/``;
    there is no authoritative in-memory block index. Intended for node-local
    same-UID process sharing.
    """

    def __init__(self, cache_dir: str, max_size_bytes: int,
                 block_size: int = 1 * 1024 * 1024,
                 high_priority_pool_ratio: float = DEFAULT_HIGH_PRIORITY_POOL_RATIO):
        if max_size_bytes <= 0:
            raise ValueError(f"Shared cache max_size_bytes must be positive, got {max_size_bytes}")
        if block_size <= 0:
            raise ValueError(f"Shared cache block_size must be positive, got {block_size}")
        ratio = validate_high_priority_pool_ratio(high_priority_pool_ratio)

        self._identity = uuid.uuid4().hex
        self._cache_dir = os.fspath(cache_dir)
        self._max_size_bytes = max_size_bytes
        self._block_size = block_size
        self._high_priority_pool_ratio = ratio
        self._file_size_cache: dict = {}
        self._staging_semaphore = threading.Semaphore(_STAGING_CONCURRENCY)

        self._root = os.path.join(self._cache_dir, SHARED_CACHE_SUBDIR)
        self._lock_path = os.path.join(self._root, "directory.lock")
        self._capacity_path = os.path.join(self._root, "capacity")
        self._high_priority_pool_ratio_path = os.path.join(
            self._root, "high-priority-pool-ratio")
        self._generation_path = os.path.join(self._root, "generation")
        self._mutation_pending_path = os.path.join(self._root, "mutation-pending")
        self._usage_path = os.path.join(self._root, "usage")
        self._dirty_path = os.path.join(self._root, "dirty")
        self._staging_dir = os.path.join(self._root, "staging")

        self._initialize()

    def _initialize(self) -> None:
        os.makedirs(self._cache_dir, exist_ok=True)
        _ensure_private_dir(self._root)
        _ensure_private_dir(self._staging_dir)

        lock = _FileLock.acquire(self._lock_path, timeout=None)
        assert lock is not None
        with lock:
            if os.path.lexists(self._capacity_path):
                existing = _read_non_negative_int(self._capacity_path)
                if existing is None or existing != self._max_size_bytes:
                    raise ValueError(
                        f"Shared cache capacity mismatch in {self._root}: "
                        f"existing={existing}, requested={self._max_size_bytes}")
            else:
                _write_atomic(self._capacity_path, str(self._max_size_bytes).encode("ascii"))

            encoded_ratio = struct.pack(">d", self._high_priority_pool_ratio).hex()
            if os.path.lexists(self._high_priority_pool_ratio_path):
                existing_ratio = _read_text_file(self._high_priority_pool_ratio_path)
                if existing_ratio is None or existing_ratio != encoded_ratio:
                    raise ValueError(
                        f"Shared cache high-priority pool ratio mismatch in {self._root}: "
                        f"existing={existing_ratio}, requested={encoded_ratio} "
                        f"({self._high_priority_pool_ratio})")
            else:
                _write_atomic(
                    self._high_priority_pool_ratio_path, encoded_ratio.encode("ascii"))

            generation = _read_text_file(self._generation_path)
            if not _is_valid_uuid(generation):
                self._mark_dirty()
                _write_atomic(self._generation_path, str(uuid.uuid4()).encode("ascii"))
                self._delete_all_blocks()
                _write_atomic(self._usage_path, b"0")
                self._clear_dirty()
            else:
                dirty = self._is_dirty()
                usage = None if dirty else _read_non_negative_int(self._usage_path)
                if dirty or usage is None or usage > self._max_size_bytes:
                    used = self._recover_usage(self._max_size_bytes)
                    _write_atomic(self._usage_path, str(used).encode("ascii"))
                    self._clear_dirty()

            self._cleanup_staging()

    def __reduce__(self):
        from pypaimon.execution.python.filesystem.caching_file_io import _restore_cache_manager
        return (
            _restore_cache_manager,
            (self._identity, type(self),
             (self._cache_dir, self._max_size_bytes, self._block_size,
              self._high_priority_pool_ratio)),
        )

    @property
    def block_size(self) -> int:
        return self._block_size

    def _mutation_pending(self) -> bool:
        return os.path.lexists(self._mutation_pending_path)

    def _read_generation(self) -> Optional[str]:
        generation = _read_text_file(self._generation_path)
        return generation if _is_valid_uuid(generation) else None

    def _is_dirty(self) -> bool:
        return os.path.lexists(self._dirty_path)

    def _mark_dirty(self) -> None:
        flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | _O_BINARY | _O_NOFOLLOW
        fd = os.open(self._dirty_path, flags, 0o600)
        os.close(fd)

    def _clear_dirty(self) -> None:
        try:
            os.unlink(self._dirty_path)
        except FileNotFoundError:
            pass

    def _block_path(self, generation: str, file_path: str, block_index: int) -> str:
        key = f"{generation}\0{file_path}\0{self._block_size}\0{block_index}"
        digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
        return os.path.join(self._root, digest[:2], digest)

    def _scan_blocks(self) -> List[Tuple[int, int, str, bool]]:
        entries: List[Tuple[int, int, str, bool]] = []
        try:
            root_entries = list(os.scandir(self._root))
        except FileNotFoundError:
            return entries
        for shard in root_entries:
            if not _SHARD_RE.match(shard.name):
                continue
            try:
                if not shard.is_dir(follow_symlinks=False):
                    continue
                files = list(os.scandir(shard.path))
            except OSError:
                continue
            for item in files:
                if not _BLOCK_RE.match(item.name):
                    continue
                try:
                    if not item.is_file(follow_symlinks=False):
                        continue
                    st = item.stat(follow_symlinks=False)
                except OSError:
                    continue
                high_priority = _read_block_high_priority(item.path)
                entries.append((st.st_mtime_ns, st.st_size, item.path, high_priority))
        return entries

    def _recover_usage(self, budget: int) -> int:
        self._cleanup_staging()
        entries = self._scan_blocks()
        total = sum(size for _, size, _, _ in entries)
        if total > budget:
            self._mark_dirty()
            entries.sort(key=lambda item: (item[0], item[2]))
            lru = PriorityLru(protected_limit(budget, self._high_priority_pool_ratio))
            for _, size, path, high_priority in entries:
                lru.put(path, None, size, high_priority=high_priority)
            while total > budget:
                evicted = lru.pop_lru()
                if evicted is None:
                    break
                path, _, size = evicted
                try:
                    os.unlink(path)
                except FileNotFoundError:
                    total -= size
                except OSError:
                    continue
                else:
                    total -= size
        return total

    def _delete_all_blocks(self) -> None:
        try:
            root_entries = list(os.scandir(self._root))
        except FileNotFoundError:
            return
        for shard in root_entries:
            if not _SHARD_RE.match(shard.name):
                continue
            if not shard.is_dir(follow_symlinks=False):
                continue
            try:
                files = list(os.scandir(shard.path))
            except FileNotFoundError:
                continue
            for item in files:
                if not _BLOCK_RE.match(item.name):
                    continue
                if not item.is_file(follow_symlinks=False):
                    continue
                try:
                    os.unlink(item.path)
                except FileNotFoundError:
                    pass

    def _cleanup_staging(self) -> None:
        try:
            entries = list(os.scandir(self._staging_dir))
        except FileNotFoundError:
            return
        flags = os.O_RDWR | _O_BINARY | _O_NOFOLLOW
        for entry in entries:
            try:
                if not entry.is_file(follow_symlinks=False):
                    continue
                fd = os.open(entry.path, flags)
            except OSError:
                continue
            lock = None
            try:
                lock = _FileLock.try_lock_fd(fd)
                if lock is None:
                    os.close(fd)
                    continue
                fd_stat = os.fstat(fd)
                path_stat = os.lstat(entry.path)
                if fd_stat.st_dev == path_stat.st_dev and fd_stat.st_ino == path_stat.st_ino:
                    try:
                        os.unlink(entry.path)
                    except FileNotFoundError:
                        pass
            except OSError:
                if lock is None:
                    try:
                        os.close(fd)
                    except OSError:
                        pass
            finally:
                if lock is not None:
                    lock.close()

    def get_block(self, file_path: str, block_index: int) -> Optional[bytes]:
        if self._mutation_pending():
            return None
        gen_before = self._read_generation()
        if gen_before is None:
            return None

        path = self._block_path(gen_before, file_path, block_index)
        flags = os.O_RDONLY | _O_BINARY | _O_NOFOLLOW
        try:
            fd = os.open(path, flags)
        except OSError:
            return None
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                return None
            raw = _read_all(fd)
        except OSError:
            return None
        finally:
            os.close(fd)

        payload = _decode_block(raw)
        if payload is None:
            return None

        if time.time() - st.st_mtime >= _TOUCH_INTERVAL_SECONDS:
            try:
                os.utime(path, None)
            except OSError:
                pass

        if self._mutation_pending() or self._read_generation() != gen_before:
            return None
        return payload

    def put_block(self, file_path: str, block_index: int, data: bytes) -> None:
        if self._mutation_pending():
            return
        gen_before = self._read_generation()
        if gen_before is None:
            return

        encoded = _encode_block(data, high_priority=is_high_priority_path(file_path))
        staged_len = len(encoded)
        if staged_len > self._max_size_bytes:
            return

        with self._staging_semaphore:
            staged_path = os.path.join(self._staging_dir, uuid.uuid4().hex)
            flags = os.O_CREAT | os.O_EXCL | os.O_RDWR | _O_BINARY | _O_NOFOLLOW
            try:
                fd = os.open(staged_path, flags, 0o600)
            except OSError:
                return

            staged_lock: Optional[_FileLock] = None
            renamed = False
            try:
                staged_lock = _FileLock.try_lock_fd(fd)
                if staged_lock is None:
                    os.close(fd)
                    return
                _write_all(fd, encoded)
                staged_stat = os.fstat(fd)

                dir_lock = _FileLock.acquire(self._lock_path, timeout=_LOCK_TIMEOUT_SECONDS)
                if dir_lock is None:
                    return
                with dir_lock:
                    if self._mutation_pending() or self._read_generation() != gen_before:
                        return
                    try:
                        path_stat = os.lstat(staged_path)
                    except OSError:
                        return
                    if (path_stat.st_dev != staged_stat.st_dev
                            or path_stat.st_ino != staged_stat.st_ino):
                        return

                    dirty = self._is_dirty()
                    used = None if dirty else _read_non_negative_int(self._usage_path)
                    need_recover = dirty or used is None or used > self._max_size_bytes

                    self._mark_dirty()
                    if need_recover:
                        used = self._recover_usage(self._max_size_bytes)

                    target_path = self._block_path(gen_before, file_path, block_index)
                    previous = _safe_file_size(target_path)
                    if used - previous + staged_len > self._max_size_bytes:
                        target_budget = min(
                            self._max_size_bytes - staged_len,
                            self._max_size_bytes - self._max_size_bytes // 10,
                        )
                        used = self._recover_usage(max(0, target_budget))
                        previous = _safe_file_size(target_path)

                    new_usage = max(0, used - previous) + staged_len
                    if new_usage > self._max_size_bytes:
                        _write_atomic(self._usage_path, str(used).encode("ascii"))
                        self._clear_dirty()
                        return

                    os.makedirs(os.path.dirname(target_path), mode=0o700, exist_ok=True)
                    if os.name != "posix":
                        staged_lock.close()
                        staged_lock = None
                    os.replace(staged_path, target_path)
                    renamed = True
                    _write_atomic(self._usage_path, str(new_usage).encode("ascii"))
                    self._clear_dirty()
            except OSError:
                return
            finally:
                if not renamed and os.name == "posix":
                    try:
                        os.unlink(staged_path)
                    except OSError:
                        pass
                if staged_lock is not None:
                    staged_lock.close()
                if not renamed and os.name != "posix":
                    try:
                        os.unlink(staged_path)
                    except OSError:
                        pass

    def get_file_size(self, file_path: str) -> int:
        if self._mutation_pending():
            return -1
        entry = self._file_size_cache.get(file_path)
        if entry is None:
            return -1
        cached_gen, size = entry
        current_gen = self._read_generation()
        if current_gen is None or current_gen != cached_gen:
            self._file_size_cache.pop(file_path, None)
            return -1
        return size

    def put_file_size(self, file_path: str, size: int) -> None:
        if self._mutation_pending():
            return
        current_gen = self._read_generation()
        if current_gen is None:
            return
        self._file_size_cache[file_path] = (current_gen, size)

    def invalidate(self, file_path: str) -> None:
        self.invalidate_paths([file_path])

    def invalidate_paths(self, paths: Iterable[str]) -> None:
        path_list = list(paths)
        if not path_list:
            return

        lock = _FileLock.acquire(self._lock_path, timeout=None)
        assert lock is not None
        with lock:
            created_marker = False
            flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | _O_BINARY | _O_NOFOLLOW
            try:
                fd = os.open(self._mutation_pending_path, flags, 0o600)
                os.close(fd)
                created_marker = True
            except FileExistsError:
                created_marker = False

            self._mark_dirty()
            _write_atomic(self._generation_path, str(uuid.uuid4()).encode("ascii"))
            self._delete_all_blocks()
            self._cleanup_staging()
            remaining_usage = sum(size for _, size, _, _ in self._scan_blocks())
            _write_atomic(self._usage_path, str(remaining_usage).encode("ascii"))
            self._clear_dirty()
            if created_marker:
                try:
                    os.unlink(self._mutation_pending_path)
                except FileNotFoundError:
                    pass

        self._file_size_cache.clear()
