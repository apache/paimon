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

"""Java ``CommitMessageSerializer`` v14 body, without an outer version header.

The caller must carry version 14 alongside these bytes, as Java's
``ManifestCommittableSerializer`` does. The data and compaction increments are
kept separate on the wire even when only the data increment is populated.
"""

from typing import List, Optional

from pypaimon.schema.data_types import DataField
from pypaimon.table.sink import BatchCommitMessage
from pypaimon.execution.common.commit_message import VERSION, CommitMessage


def serialize_commit_message(message: BatchCommitMessage,
                             partition_fields: List[DataField]) -> bytes:
    """Return the unframed Java v14 ``CommitMessageSerializer.serialize`` bytes."""
    if not isinstance(message, CommitMessage):
        return message.serialize()
    from pypaimon.execution.common.commit_rows import serialize_commit_message as encode
    return encode(message, partition_fields)


def deserialize_commit_message(data: bytes, partition_fields: List[DataField],
                               key_fields: Optional[List[DataField]] = None,
                               version: int = VERSION) -> CommitMessage:
    """Read a Java v14 body; ``version`` is supplied by the enclosing format."""
    from pypaimon.execution.python.write.commit_message_serializer import deserialize_commit_message as decode
    return decode(data, partition_fields, key_fields, version)
