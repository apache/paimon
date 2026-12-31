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

"""Lazy initialization and ownership of a standalone vector index reader."""

import threading


class LazyVindexReader:
    """Open one backend at a time and allow reopening after close."""

    def __init__(self):
        self.backend = None
        self._loading = None
        self._load_lock = threading.RLock()
        self._generation = 0

    def load(self, factory):
        if self.backend is not None:
            return
        with self._load_lock:
            if self.backend is not None:
                return
            generation = self._generation
            reader = factory()
            # FileIO initialization can reenter the public reader's close().
            # Its candidate must then be released instead of being published.
            if generation == self._generation:
                self._loading = reader
                try:
                    reader._ensure_loaded()
                finally:
                    self._loading = None
            if generation != self._generation:
                cancelled = RuntimeError('Vector index reader closed during initialization')
                try:
                    reader.close()
                except BaseException as error:
                    raise cancelled from error
                raise cancelled
            self.backend = reader

    def close(self):
        # The loader waits for its own input callbacks. Let it close the candidate
        # after those reads finish. Unrelated callers still wait for initialization.
        loading = self._loading
        if loading is not None and loading._in_read_callback() is True:
            self._generation += 1
            return
        with self._load_lock:
            self._generation += 1
            reader, self.backend = self.backend, None
        if reader is not None:
            reader.close()
