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

from typing import List, Optional

import pyarrow

from pypaimon.common.time_utils import local_datetime_to_millis
from pypaimon.execution.python.read.system.timestamps import metadata_local_millis
from pypaimon.execution.python.tag_manager import duration_to_iso8601


_TIMESTAMP_TYPE = pyarrow.timestamp("ms")


def build_rows(table, predicate) -> pyarrow.Table:
    names: List[str] = []
    snapshot_ids: List[int] = []
    schema_ids: List[int] = []
    commit_times: List[int] = []
    record_counts: List[Optional[int]] = []
    create_times: List[Optional[int]] = []
    time_retained: List[Optional[str]] = []

    for name in table.list_tags():
        tag = table.get_tag(name)
        if tag is None:
            continue
        names.append(name)
        snapshot_ids.append(int(tag.id))
        schema_ids.append(int(tag.schema_id))
        commit_times.append(metadata_local_millis(tag.time_millis))
        record_counts.append(
            None if tag.total_record_count is None
            else int(tag.total_record_count))
        create_times.append(
            None if tag.tag_create_time is None
            else local_datetime_to_millis(tag.tag_create_time))
        time_retained.append(
            None if tag.tag_time_retained is None
            else duration_to_iso8601(tag.tag_time_retained))

    return pyarrow.table({
        "tag_name": pyarrow.array(names, type=pyarrow.string()),
        "snapshot_id": pyarrow.array(snapshot_ids, type=pyarrow.int64()),
        "schema_id": pyarrow.array(schema_ids, type=pyarrow.int64()),
        "commit_time": pyarrow.array(commit_times, type=_TIMESTAMP_TYPE),
        "record_count": pyarrow.array(record_counts, type=pyarrow.int64()),
        "create_time": pyarrow.array(create_times, type=_TIMESTAMP_TYPE),
        "time_retained": pyarrow.array(time_retained, type=pyarrow.string()),
    })
