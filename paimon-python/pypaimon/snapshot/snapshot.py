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

import operator
import uuid as uuid_module
from dataclasses import dataclass, fields
from typing import Optional

from pypaimon.common.json_util import json_field, optional_json_field

BATCH_COMMIT_IDENTIFIER = 0x7fffffffffffffff


def validate_commit_identifier(value):
    """Normalize Python integer-like values before preparing or publishing files."""
    identifier = operator.index(value)
    if not -(1 << 63) <= identifier < (1 << 63):
        raise OverflowError('commit_identifier must fit in a signed 64-bit integer')
    return identifier


@dataclass
class Snapshot:
    # Required fields
    version: int = json_field("version")
    id: int = json_field("id")
    schema_id: int = json_field("schemaId")
    base_manifest_list: str = json_field("baseManifestList")
    delta_manifest_list: str = json_field("deltaManifestList")
    total_record_count: int = json_field("totalRecordCount")
    delta_record_count: int = json_field("deltaRecordCount")
    commit_user: str = json_field("commitUser")
    commit_identifier: int = json_field("commitIdentifier")
    commit_kind: str = json_field("commitKind")
    time_millis: int = json_field("timeMillis")
    # Optional fields with defaults
    base_manifest_list_size: Optional[int] = optional_json_field("baseManifestListSize", "non_null")
    delta_manifest_list_size: Optional[int] = optional_json_field("deltaManifestListSize", "non_null")
    changelog_manifest_list: Optional[str] = optional_json_field("changelogManifestList", "non_null")
    changelog_manifest_list_size: Optional[int] = optional_json_field("changelogManifestListSize", "non_null")
    index_manifest: Optional[str] = optional_json_field("indexManifest", "non_null")
    changelog_record_count: Optional[int] = optional_json_field("changelogRecordCount", "non_null")
    watermark: Optional[int] = optional_json_field("watermark", "non_null")
    statistics: Optional[str] = optional_json_field("statistics", "non_null")
    next_row_id: Optional[int] = optional_json_field("nextRowId", "non_null")
    properties: Optional[dict] = optional_json_field("properties", "non_null")
    uuid: Optional[str] = json_field(
        "uuid",
        default_factory=lambda: str(uuid_module.uuid4()),
        metadata={
            "json_include": "non_null",
            "json_missing_default": None,
        },
    )
    writer_version: Optional[str] = optional_json_field("writerVersion", "non_null")
    log_offsets: Optional[dict] = optional_json_field("logOffsets", "non_null")
    operation: Optional[str] = optional_json_field("operation", "non_null")
    refresh_state: Optional[dict] = optional_json_field("refreshState", "non_null")

    def _snapshot_fields(self):
        """Copy only snapshot fields, including when the source is a tag."""
        return {f.name: getattr(self, f.name) for f in fields(Snapshot)}
