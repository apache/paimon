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

"""Host-local block cache for Python workers."""

import hashlib
import os
import sqlite3
import threading
import time
from contextlib import contextmanager, suppress


class SharedDiskCacheManager:
    """SQLite owns the blocks, LRU and byte count in a single transaction."""

    def __init__(self, directory, max_size, block_size):
        if max_size <= 0 or block_size <= 0:
            raise ValueError("Shared cache size and block size must be positive")
        if os.name != 'posix':
            raise ValueError("Shared disk cache requires POSIX file locking")
        self.directory = os.path.join(directory, 'paimon-python-shared-v1')
        self.max_size = max_size
        self.block_size = block_size
        self._local = threading.local()
        os.makedirs(self.directory, mode=0o700, exist_ok=True)
        with self.load_lock('init'):
            self._db.executescript("""
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS blocks (
                    path TEXT, width INTEGER, block INTEGER, data BLOB, accessed INTEGER,
                    UNIQUE(path, width, block));
                CREATE INDEX IF NOT EXISTS lru ON blocks(accessed);
                CREATE TABLE IF NOT EXISTS usage (id INTEGER PRIMARY KEY, bytes INTEGER);
                INSERT OR IGNORE INTO usage VALUES (1, 0);
                CREATE TRIGGER IF NOT EXISTS added AFTER INSERT ON blocks BEGIN
                    UPDATE usage SET bytes = bytes + length(new.data);
                END;
                CREATE TRIGGER IF NOT EXISTS removed AFTER DELETE ON blocks BEGIN
                    UPDATE usage SET bytes = bytes - length(old.data);
                END;
            """)

    def __reduce__(self):
        from pypaimon.execution.python.filesystem.caching_file_io import _restore_cache_manager
        args = (os.path.dirname(self.directory), self.max_size, self.block_size)
        return _restore_cache_manager, (self.directory, type(self), args)

    @property
    def _db(self):
        if getattr(self._local, 'pid', None) != os.getpid():
            db = sqlite3.connect(os.path.join(self.directory, 'blocks.sqlite'))
            db.execute('PRAGMA synchronous=NORMAL')
            self._local.db = db
            self._local.pid = os.getpid()
        return self._local.db

    @contextmanager
    def load_lock(self, path):
        import fcntl
        # Bound lock files and keep remote I/O outside SQLite transactions.
        stripe = hashlib.sha256(path.encode()).hexdigest()[:3]
        with open(os.path.join(self.directory, stripe + '.lock'), 'a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            yield

    def get_block(self, path, index):
        try:
            db = self._db
            row = db.execute('SELECT rowid, data, accessed FROM blocks WHERE path=? AND width=? AND block=?',
                             (path, self.block_size, index)).fetchone()
        except sqlite3.OperationalError:
            return None
        if row is None:
            return None
        # Avoid a write transaction on every hot read.
        now = int(time.time())
        if row[2] < now:
            with suppress(sqlite3.OperationalError), db:
                db.execute('UPDATE blocks SET accessed=? WHERE rowid=? AND accessed<?', (now, row[0], now))
        return row[1]

    def put_block(self, path, index, data):
        if len(data) > self.max_size:
            return
        # A busy or full disk must not turn a successful remote read into a failure.
        with suppress(sqlite3.OperationalError), self._db as db:
            db.execute('INSERT OR IGNORE INTO blocks VALUES (?, ?, ?, ?, ?)',
                       (path, self.block_size, index, data, int(time.time())))
            while db.execute('SELECT bytes FROM usage').fetchone()[0] > self.max_size:
                db.execute('DELETE FROM blocks WHERE rowid=(SELECT rowid FROM blocks ORDER BY accessed LIMIT 1)')

    def load_size(self, path, file_io):
        # Reserve block -1 for the file length.
        data = self.get_block(path, -1)
        if data is None:
            with self.load_lock(path):
                data = self.get_block(path, -1)
                if data is None:
                    size = file_io.get_file_size(path)
                    self.put_block(path, -1, size.to_bytes(8, 'little'))
                    return size
        return int.from_bytes(data, 'little')

    def invalidate(self, path):
        with self.load_lock(path), self._db as db:
            db.execute('DELETE FROM blocks WHERE path=?', (path,))
