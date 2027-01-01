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

"""Python manifest records for index files and deletion vectors."""

from dataclasses import dataclass
from typing import Dict, Optional

from pypaimon.common.metadata import same_fields
from pypaimon.globalindex.global_index_meta import GlobalIndexMeta


@dataclass(unsafe_hash=True)
class DeletionVectorMeta:
    """Metadata of deletion vector."""

    data_file_name: str
    offset: int
    length: int
    cardinality: Optional[int] = None

    def __eq__(self, other: object) -> bool:
        return same_fields(DeletionVectorMeta, self, other)


@dataclass
class IndexFileMeta:
    """Metadata for an index file."""

    index_type: str
    file_name: str
    file_size: int
    row_count: int
    # For deletion vector index - maps data file name to DeletionVectorMeta
    dv_ranges: Optional[Dict[str, DeletionVectorMeta]] = None
    # External path for the index file (optional)
    external_path: Optional[str] = None
    # For global index
    global_index_meta: Optional[GlobalIndexMeta] = None

    def __eq__(self, other: object) -> bool:
        return same_fields(IndexFileMeta, self, other)

    def __hash__(self):
        ranges = None if self.dv_ranges is None else frozenset(self.dv_ranges.items())
        return hash((self.index_type, self.file_name, self.file_size, self.row_count,
                     ranges, self.external_path, self.global_index_meta))
