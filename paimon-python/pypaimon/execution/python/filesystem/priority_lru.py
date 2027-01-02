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

"""Two-pool priority LRU for protecting meta and global-index cache blocks."""

import math
from collections import OrderedDict
from typing import Any, List, Optional, Tuple

from pypaimon.execution.python.utils.file_type import FileType

DEFAULT_HIGH_PRIORITY_POOL_RATIO = 0.25
_UNLIMITED_CACHE_SIZE = 2 ** 63 - 1


def validate_high_priority_pool_ratio(ratio: float) -> float:
    if isinstance(ratio, bool) or not math.isfinite(ratio) or not (0.0 <= ratio < 1.0):
        raise ValueError(
            "local-cache.high-priority-pool-ratio must be a finite number in [0.0, 1.0), "
            f"got {ratio!r}")
    return float(ratio)


def is_high_priority_path(file_path: str) -> bool:
    return FileType.classify(file_path) in (FileType.META, FileType.GLOBAL_INDEX)


def protected_limit(max_size_bytes: int, ratio: float) -> int:
    if ratio == 0.0:
        return 0
    if max_size_bytes >= _UNLIMITED_CACHE_SIZE:
        return _UNLIMITED_CACHE_SIZE
    return int(max_size_bytes * ratio)


class PriorityLru:
    """Two-pool LRU with a size-bounded protected pool for high-priority entries."""

    def __init__(self, protected_limit_bytes: int):
        self._protected_limit = max(0, protected_limit_bytes)
        self._protected_size = 0
        self._protected = OrderedDict()
        self._regular = OrderedDict()

    def contains(self, key: Any) -> bool:
        return key in self._protected or key in self._regular

    def __contains__(self, key: Any) -> bool:
        return self.contains(key)

    def __len__(self) -> int:
        return len(self._protected) + len(self._regular)

    def __bool__(self) -> bool:
        return bool(self._protected or self._regular)

    def keys(self) -> List[Any]:
        return list(self._protected.keys()) + list(self._regular.keys())

    def get(self, key: Any, high_priority: bool = False) -> Optional[Any]:
        entry = self._protected.get(key)
        if entry is not None:
            self._protected.move_to_end(key)
            return entry[0]
        entry = self._regular.get(key)
        if entry is None:
            return None
        if high_priority and self._protected_limit > 0:
            self._regular.pop(key)
            self._protected[key] = entry
            self._protected_size += entry[1]
            self._demote_excess()
        else:
            self._regular.move_to_end(key)
        return entry[0]

    def put(self, key: Any, value: Any, size: int,
            high_priority: bool = False) -> Optional[Tuple[Any, int]]:
        previous = self.pop(key)
        if high_priority and self._protected_limit > 0:
            self._protected[key] = (value, size)
            self._protected_size += size
            self._demote_excess()
        else:
            self._regular[key] = (value, size)
        return previous

    def pop(self, key: Any) -> Optional[Tuple[Any, int]]:
        entry = self._protected.pop(key, None)
        if entry is not None:
            self._protected_size -= entry[1]
            return entry
        return self._regular.pop(key, None)

    def pop_lru(self) -> Optional[Tuple[Any, Any, int]]:
        if self._regular:
            key, (value, size) = self._regular.popitem(last=False)
            return (key, value, size)
        if self._protected:
            key, (value, size) = self._protected.popitem(last=False)
            self._protected_size -= size
            return (key, value, size)
        return None

    def _demote_excess(self) -> None:
        while self._protected_size > self._protected_limit and self._protected:
            key, entry = self._protected.popitem(last=False)
            self._protected_size -= entry[1]
            self._regular[key] = entry
