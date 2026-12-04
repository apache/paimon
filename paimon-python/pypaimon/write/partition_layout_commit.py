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

"""Reject commits whose staged files use a stale partition directory layout."""

from typing import List

from pypaimon.schema.schema_manager import _partition_layout
from pypaimon.write.commit_message import CommitMessage


def reject_stale_partition_layout_messages(table, messages: List[CommitMessage]) -> None:
    """Raise when native or Python commits carry files from an older layout."""
    if not messages:
        return
    schema_manager = getattr(table, 'schema_manager', None)
    if schema_manager is None:
        return
    latest_schema = schema_manager.latest()
    if latest_schema is None:
        return
    latest = _partition_layout(latest_schema.options)
    schemas = {latest_schema.id: latest_schema}
    for message in messages:
        schema_ids = set()
        for file in message.new_files + message.changelog_files:
            schema_ids.add(file.schema_id)
        for schema_id in schema_ids:
            if schema_id == latest_schema.id:
                continue
            file_schema = schemas.get(schema_id)
            if file_schema is None:
                file_schema = schema_manager.get_schema(schema_id)
                if file_schema is None:
                    from pypaimon.common.identifier import DEFAULT_MAIN_BRANCH
                    branch = table.current_branch()
                    if branch != DEFAULT_MAIN_BRANCH:
                        file_schema = schema_manager.copy_with_branch(
                            DEFAULT_MAIN_BRANCH).get_schema(schema_id)
                if file_schema is None:
                    continue
                schemas[schema_id] = file_schema
            written = _partition_layout(file_schema.options)
            if written != latest:
                raise RuntimeError(
                    "Cannot commit files written with partition layout "
                    "partition.default-name={}, partition.legacy-name={} "
                    "after it changed to partition.default-name={}, "
                    "partition.legacy-name={}.".format(
                        written[0], str(written[1]).lower(),
                        latest[0], str(latest[1]).lower()))
