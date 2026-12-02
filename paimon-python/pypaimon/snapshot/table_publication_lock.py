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

"""Process-local lock shared by snapshot publication and schema alters."""

import threading
from typing import Dict, Tuple

_LOCKS: Dict[Tuple[str, str], threading.RLock] = {}
_META = threading.Lock()


def publication_lock(table_path: str, branch: str = "main") -> threading.RLock:
    """Return a re-entrant lock for one table branch."""
    key = (table_path.rstrip("/"), branch)
    with _META:
        lock = _LOCKS.get(key)
        if lock is None:
            lock = threading.RLock()
            _LOCKS[key] = lock
        return lock
