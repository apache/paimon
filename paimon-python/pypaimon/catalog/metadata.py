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

import time
from dataclasses import dataclass
from typing import Dict, Generic, List, Optional

from pypaimon.common.java_string import is_blank
from pypaimon.common.json_util import JSON, T, json_field
from pypaimon.snapshot.snapshot import Snapshot


@dataclass
class PagedList(Generic[T]):
    elements: List[T]
    next_page_token: Optional[str] = None


@dataclass
class TableSnapshot:
    """Snapshot and aggregate statistics returned by a catalog."""

    snapshot: Snapshot = json_field("snapshot")
    record_count: int = json_field("recordCount")
    file_size_in_bytes: int = json_field("fileSizeInBytes")
    file_count: int = json_field("fileCount")
    last_file_creation_time: int = json_field("lastFileCreationTime")


@dataclass
class PartitionStatistics:
    """Partition changes published with a snapshot in the REST catalog."""

    spec: Dict[str, str] = json_field("spec", default_factory=dict)
    record_count: int = json_field("recordCount", default=0)
    file_size_in_bytes: int = json_field("fileSizeInBytes", default=0)
    file_count: int = json_field("fileCount", default=0)
    last_file_creation_time: int = json_field("lastFileCreationTime", default_factory=lambda: int(time.time() * 1000))
    total_buckets: int = json_field("totalBuckets", default=0)

    def to_dict(self):
        return JSON.dataclass_to_dict(self)


@dataclass
class Partition(PartitionStatistics):
    """Partition data model matching Java org.apache.paimon.partition.Partition."""

    FIELD_DONE = "done"
    FIELD_OPTIONS = "options"

    done: bool = json_field(FIELD_DONE, default=False)
    created_at: Optional[int] = json_field("createdAt", default=None)
    created_by: Optional[str] = json_field("createdBy", default=None)
    updated_at: Optional[int] = json_field("updatedAt", default=None)
    updated_by: Optional[str] = json_field("updatedBy", default=None)
    options: Optional[Dict[str, str]] = json_field(FIELD_OPTIONS, default=None)


@dataclass
class GetTagResponse:
    """Response for getting a tag.

    Mirrors Java ``GetTagResponse`` (paimon-api/.../rest/responses/GetTagResponse.java).
    """
    FIELD_TAG_NAME = "tagName"
    FIELD_SNAPSHOT = "snapshot"
    FIELD_TAG_CREATE_TIME = "tagCreateTime"
    FIELD_TAG_TIME_RETAINED = "tagTimeRetained"

    tag_name: Optional[str] = json_field(FIELD_TAG_NAME, default=None)
    snapshot: Optional[Snapshot] = json_field(FIELD_SNAPSHOT, default=None)
    tag_create_time: Optional[int] = json_field(FIELD_TAG_CREATE_TIME, default=None)
    tag_time_retained: Optional[str] = json_field(FIELD_TAG_TIME_RETAINED, default=None)


@dataclass
class SemanticViewDefinition:
    format: str
    content: str

    def __post_init__(self):
        if not isinstance(self.format, str) or is_blank(self.format):
            raise ValueError("Semantic view format must not be blank")
        if not isinstance(self.content, str) or is_blank(self.content):
            raise ValueError("Semantic view content must not be blank")
        if len(self.content.encode('utf-8')) > 1024 * 1024:
            raise ValueError("Semantic view content must not exceed 1 MiB in UTF-8")


@dataclass
class SemanticView:
    name: str
    definition: SemanticViewDefinition

    def __post_init__(self):
        if not isinstance(self.name, str) or is_blank(self.name):
            raise ValueError("Semantic view name must not be blank")
        if self.definition is None:
            raise ValueError("Semantic view definition must not be null")
