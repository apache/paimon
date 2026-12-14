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

import multiprocessing
import os
import tempfile
import threading
import time
import unittest


class TablePublicationLockTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.temp_dir = tempfile.mkdtemp()

    def test_fcntl_record_lock_blocks_publication_lock(self):
        if os.name == "nt":
            self.skipTest("POSIX record locks are not used on Windows")
        lock_path = os.path.join(self.temp_dir, "fcntl_compat.lock")
        ready_path = os.path.join(self.temp_dir, "fcntl_ready")
        release_path = os.path.join(self.temp_dir, "fcntl_release")

        holder = multiprocessing.Process(
            target=_hold_fcntl_record_lock,
            args=(lock_path, ready_path, release_path),
            daemon=True)
        holder.start()
        try:
            self.assertTrue(_wait_for_file(ready_path, timeout=10))
            acquired = threading.Event()
            failure = []

            def acquire_python_lock():
                from pypaimon.snapshot.table_publication_lock import (
                    _PublicationLock,
                )
                lock = _PublicationLock(lock_path, True)
                try:
                    lock.acquire()
                    acquired.set()
                except Exception as error:
                    failure.append(error)
                finally:
                    if acquired.is_set():
                        lock.release()

            worker = threading.Thread(target=acquire_python_lock, daemon=True)
            worker.start()
            time.sleep(0.5)
            self.assertFalse(
                acquired.is_set(),
                "Python lock should block on fcntl record lock",
            )
            open(release_path, "w", encoding="utf-8").close()
            worker.join(timeout=10)
            self.assertTrue(
                acquired.is_set(),
                "Python lock should acquire after release",
            )
            self.assertEqual([], failure)
        finally:
            holder.join(timeout=10)


def _hold_fcntl_record_lock(lock_path, ready_path, release_path):
    import fcntl
    import os as _os

    directory = _os.path.dirname(lock_path)
    _os.makedirs(directory, exist_ok=True)
    fd = _os.open(lock_path, _os.O_CREAT | _os.O_RDWR, 0o644)
    try:
        fcntl.lockf(fd, fcntl.LOCK_EX)
        open(ready_path, "w", encoding="utf-8").close()
        while not _os.path.exists(release_path):
            time.sleep(0.05)
    finally:
        fcntl.lockf(fd, fcntl.LOCK_UN)
        _os.close(fd)


def _wait_for_file(path, timeout):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if os.path.exists(path):
            return True
        time.sleep(0.05)
    return False


if __name__ == "__main__":
    unittest.main()
