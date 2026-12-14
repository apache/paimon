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

"""Cross-process lock shared by snapshot publication and schema alters."""

import errno
import os
import threading
from typing import Dict, Optional, Tuple

from pypaimon.common.file_io import FileIO

_LOCKS: Dict[Tuple[int, str, str], "_PublicationLock"] = {}
_META = threading.Lock()


def cross_process_publication_lock_available(
        file_io: FileIO, table_path: str) -> bool:
    """True when advisory locking can synchronize processes on this table path."""
    from pypaimon.common.file_io import _is_local_path
    from pypaimon.filesystem.local_file_io import FuseLocalFileIO, LocalFileIO

    if isinstance(file_io, FuseLocalFileIO):
        return True
    if isinstance(file_io, LocalFileIO) and _is_local_path(table_path):
        return True
    return False


def _lock_file_uri(table_path: str, branch: str) -> str:
    from pypaimon.branch.branch_manager import BranchManager

    branch_path = BranchManager.branch_path(table_path, branch)
    # Hidden at the branch root so value-only format tables never gain a schema/ directory.
    return f"{branch_path.rstrip('/')}/.publication.lock"


def _resolve_local_lock_path(file_io: FileIO, table_path: str, branch: str) -> str:
    from pypaimon.filesystem.local_file_io import LocalFileIO

    lock_uri = _lock_file_uri(table_path, branch)
    if isinstance(file_io, LocalFileIO):
        return str(file_io._to_file(lock_uri))
    raise ValueError(
        "cross-process publication lock requested for non-local FileIO: "
        f"{type(file_io).__name__}")


class _PublicationLock:
    """Re-entrant lock; uses a local lock file when cross-process locking is available."""

    def __init__(self, lock_file: Optional[str], cross_process: bool):
        self._lock_file = lock_file
        self._cross_process = cross_process
        self._process = threading.Lock()
        self._local = threading.local()

    def _nesting(self) -> int:
        return getattr(self._local, "nesting", 0)

    def _set_nesting(self, value: int) -> None:
        self._local.nesting = value

    def _fd(self):
        return getattr(self._local, "fd", None)

    def _set_fd(self, fd):
        self._local.fd = fd

    def _acquire_cross_process(self) -> None:
        directory = os.path.dirname(self._lock_file)
        os.makedirs(directory, exist_ok=True)
        fd = os.open(self._lock_file, os.O_CREAT | os.O_RDWR, 0o644)
        try:
            while True:
                try:
                    if os.name == "nt":
                        import msvcrt

                        msvcrt.locking(fd, msvcrt.LK_LOCK, 1)
                    else:
                        import fcntl

                        # POSIX record locks (fcntl) interoperate with Java FileChannel.lock().
                        fcntl.lockf(fd, fcntl.F_LOCK)
                    break
                except OSError as exc:
                    if exc.errno != errno.EINTR:
                        os.close(fd)
                        raise
        except Exception:
            os.close(fd)
            raise
        self._set_fd(fd)

    def _release_cross_process(self) -> None:
        fd = self._fd()
        if fd is None:
            return
        try:
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.lockf(fd, fcntl.F_ULOCK)
        finally:
            os.close(fd)
            self._set_fd(None)

    def acquire(self) -> None:
        nesting = self._nesting()
        if nesting > 0:
            self._set_nesting(nesting + 1)
            return
        self._process.acquire()
        try:
            if self._cross_process:
                self._acquire_cross_process()
            self._set_nesting(1)
        except Exception:
            self._process.release()
            raise

    def release(self) -> None:
        nesting = self._nesting()
        if nesting <= 0:
            raise RuntimeError("publication lock released without being acquired")
        if nesting > 1:
            self._set_nesting(nesting - 1)
            return
        try:
            if self._cross_process:
                self._release_cross_process()
        finally:
            self._set_nesting(0)
            self._process.release()

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.release()
        return False


def publication_lock(
        file_io: FileIO, table_path: str, branch: str = "main") -> _PublicationLock:
    """Return a publication lock for one table branch."""
    normalized_path = table_path.rstrip("/")
    cross_process = cross_process_publication_lock_available(file_io, normalized_path)
    lock_file = (
        _resolve_local_lock_path(file_io, normalized_path, branch)
        if cross_process
        else None
    )
    key = (id(file_io), normalized_path, branch)
    with _META:
        lock = _LOCKS.get(key)
        if lock is None:
            lock = _PublicationLock(lock_file, cross_process)
            _LOCKS[key] = lock
        return lock
