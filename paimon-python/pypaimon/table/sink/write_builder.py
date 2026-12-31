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

"""Batch write interfaces shared by writable tables."""

from abc import ABC, abstractmethod
from typing import List, NamedTuple, Optional, Sequence, TYPE_CHECKING

if TYPE_CHECKING:
    from typing import Union

    from pypaimon.execution.native.write.native_update import NativeBatchTableUpdate
    from pypaimon.execution.python.write.table_update import PythonBatchTableUpdate

    BatchUpdate = Union[NativeBatchTableUpdate, PythonBatchTableUpdate]


class WrittenFile(NamedTuple):
    """File statistics reported to connectors by a batch writer."""

    file_name: str
    row_count: int
    file_size: int


class BatchCommitMessage(ABC):
    @abstractmethod
    def is_empty(self) -> bool:
        """Return whether this message makes no changes."""

    @abstractmethod
    def written_files(self) -> List[WrittenFile]:
        """Return statistics for newly written data files."""


class BatchTableWrite(ABC):
    def prepare_for_task(self) -> None:
        """Keep a distributed task's output invisible until its messages are committed.

        Snapshot-based writers already have this property.
        """

    @abstractmethod
    def write_arrow(self, data) -> None:
        """Write an Arrow table."""

    @abstractmethod
    def write_arrow_batch(self, data) -> None:
        """Write an Arrow record batch."""

    @abstractmethod
    def write_pandas(self, dataframe) -> None:
        """Write a pandas DataFrame."""

    @abstractmethod
    def prepare_commit(self) -> Sequence[BatchCommitMessage]:
        """Return messages for the corresponding committer."""

    @abstractmethod
    def abort(self) -> None:
        """Discard this writer's uncommitted output."""

    @abstractmethod
    def close(self) -> None:
        """Release writer resources."""


class BatchTableCommit(ABC):
    @abstractmethod
    def commit(self, commit_messages) -> None:
        """Publish the prepared messages."""

    def truncate_table(self) -> None:
        raise NotImplementedError("%s does not support truncate." % type(self).__name__)

    def truncate_partitions(self, partitions) -> None:
        raise NotImplementedError("%s does not support partition truncation." % type(self).__name__)

    @abstractmethod
    def abort(self, commit_messages) -> None:
        """Discard messages known to be uncommitted."""

    @abstractmethod
    def close(self) -> None:
        """Release committer resources."""


class BatchWriteBuilder(ABC):
    @abstractmethod
    def overwrite(self, static_partition: Optional[dict] = None) -> "BatchWriteBuilder":
        """Overwrite the table or a specified partition."""

    @abstractmethod
    def new_write(self) -> BatchTableWrite:
        """Create a writer with the current settings."""

    def new_update(self) -> "BatchUpdate":
        """Create an updater when the table supports row-level updates."""
        raise NotImplementedError("%s does not support updates." % type(self).__name__)

    @abstractmethod
    def new_commit(self) -> BatchTableCommit:
        """Create a committer for messages produced by this builder's writers."""
