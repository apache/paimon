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

"""Bounded I/O resources for repeated reads of immutable snapshot files."""
import os
import threading
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor


class RangeReadSession:
    """Own a process-local executor and a bounded collection of idle streams."""

    def __init__(self, capacity):
        self.pid = os.getpid()
        self.executor = ThreadPoolExecutor(max_workers=capacity)
        self._lock = threading.Lock()
        self._idle = OrderedDict()
        self._capacity = capacity
        self._closed = False

    def acquire(self, file_io, path):
        # A checked-out stream belongs to exactly one lane until released.
        with self._lock:
            for key in reversed(self._idle):
                if key[0] == path:
                    return self._idle.pop(key)
        return file_io.new_input_stream(path)

    def release(self, path, stream):
        with self._lock:
            if not self._closed:
                self._idle[(path, id(stream))] = stream
                if len(self._idle) <= self._capacity:
                    return
                _, stream = self._idle.popitem(last=False)
        stream.close()

    def close(self):
        if self.pid != os.getpid():
            return
        self.executor.shutdown()
        with self._lock:
            self._closed = True
            idle, self._idle = self._idle, OrderedDict()
        error = None
        for stream in idle.values():
            try:
                stream.close()
            except Exception as exc:
                if error is None:
                    error = exc
        if error is not None:
            raise error
