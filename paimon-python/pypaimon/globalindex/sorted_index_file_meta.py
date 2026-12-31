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

"""Manifest-level min/max metadata for one sorted global index file."""

from dataclasses import dataclass
from typing import Optional


@dataclass
class SortedIndexFileMeta:
    """Metadata shared by sorted global indexes such as btree and bitmap."""

    FORMAT_VERSION_WITH_NULL_FLAGS = 1
    FIRST_KEY_IS_NULL = 1
    LAST_KEY_IS_NULL = 1 << 1

    first_key: Optional[bytes]
    last_key: Optional[bytes]
    has_nulls: bool

    def only_nulls(self) -> bool:
        return self.first_key is None and self.last_key is None

    def serialize(self) -> bytes:
        from pypaimon.execution.python.globalindex.sorted_index_file_meta import serialize
        return serialize(self)

    @classmethod
    def deserialize(cls, data: bytes) -> 'SortedIndexFileMeta':
        from pypaimon.execution.python.globalindex.sorted_index_file_meta import deserialize
        return deserialize(cls, data)
