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

"""ConsumerManager for persisting streaming read progress."""

import re
from datetime import datetime
from typing import Dict, List, Optional

from pypaimon.consumer.consumer import Consumer
from pypaimon.common.identifier import DEFAULT_MAIN_BRANCH

BRANCH_PREFIX = "branch-"


def _branch_path(table_path: str, branch: str) -> str:
    """Return the path string of a branch."""
    if _is_main_branch(branch):
        return table_path
    return f"{table_path}/branch/{BRANCH_PREFIX}{branch}"


def _is_main_branch(branch: str) -> bool:
    """Check if branch is main branch."""
    return branch == DEFAULT_MAIN_BRANCH


def _normalize_branch(branch: Optional[str]) -> str:
    """Normalize branch name, use DEFAULT_MAIN_BRANCH if None or empty."""
    if not branch or not branch.strip():
        return DEFAULT_MAIN_BRANCH
    return branch


class ConsumerManager:
    """Manages consumer state stored at {table_path}/consumer/consumer-{id}."""

    CONSUMER_PREFIX = "consumer-"

    def __init__(self, file_io, table_path: str,
                 branch: Optional[str] = None, *, table=None):
        self._file_io = file_io
        self._table_path = table_path
        self._branch = _normalize_branch(branch)
        self._table = table

    def _native_manager(self):
        if self._table is None or self._table.file_io is not self._file_io:
            return None
        native = self._table._native_metadata_table()
        return None if native is None else native.consumer_manager(branch=self._branch)

    @staticmethod
    def _validate_consumer_id(consumer_id: str) -> None:
        """Validate consumer_id to prevent path traversal."""
        if not consumer_id:
            raise ValueError("consumer_id cannot be empty")
        if '/' in consumer_id or '\\' in consumer_id:
            raise ValueError(
                f"consumer_id cannot contain path separators: {consumer_id}"
            )
        if consumer_id in ('.', '..'):
            raise ValueError(
                f"consumer_id cannot be a relative path component: {consumer_id}"
            )

    def _consumer_directory(self) -> str:
        """Return the path to consumer directory."""
        branch_table_path = _branch_path(self._table_path, self._branch)
        return f"{branch_table_path}/consumer"

    def _consumer_path(self, consumer_id: str) -> str:
        """Return the path to a consumer file."""
        self._validate_consumer_id(consumer_id)
        consumer_dir = self._consumer_directory()
        return f"{consumer_dir}/{self.CONSUMER_PREFIX}{consumer_id}"

    def _list_consumer_ids(self) -> List[str]:
        """List all consumer IDs."""
        consumer_dir = self._consumer_directory()
        if not self._file_io.exists(consumer_dir):
            return []

        consumer_ids = []
        for status in self._file_io.list_status(consumer_dir):
            if status.base_name and status.base_name.startswith(
                    self.CONSUMER_PREFIX):
                consumer_id = status.base_name[len(self.CONSUMER_PREFIX):]
                consumer_ids.append(consumer_id)
        return consumer_ids

    def consumer(self, consumer_id: str) -> Optional[Consumer]:
        """Get consumer state, or None if not found."""
        native = self._native_manager()
        if native is not None:
            self._validate_consumer_id(consumer_id)
            next_snapshot = native.get(consumer_id)
            return None if next_snapshot is None else Consumer(next_snapshot)
        path = self._consumer_path(consumer_id)
        return Consumer.from_path(self._file_io, path)

    def reset_consumer(self, consumer_id: str, consumer: Consumer) -> None:
        """Write or update consumer state."""
        native = self._native_manager()
        if native is not None:
            self._validate_consumer_id(consumer_id)
            return native.reset(consumer_id, consumer.next_snapshot)
        path = self._consumer_path(consumer_id)
        self._file_io.overwrite_file_utf8(path, consumer.to_json())

    def delete_consumer(self, consumer_id: str) -> None:
        """Delete a consumer."""
        native = self._native_manager()
        if native is not None:
            self._validate_consumer_id(consumer_id)
            return native.delete(consumer_id)
        path = self._consumer_path(consumer_id)
        self._file_io.delete_quietly(path)

    def min_next_snapshot(self) -> Optional[int]:
        """Get minimum next snapshot among all consumers."""
        native = self._native_manager()
        if native is not None:
            return native.min_next_snapshot()
        consumer_ids = self._list_consumer_ids()
        if not consumer_ids:
            return None

        min_snapshot = None
        for consumer_id in consumer_ids:
            consumer = self.consumer(consumer_id)
            if consumer:
                if min_snapshot is None or consumer.next_snapshot < min_snapshot:
                    min_snapshot = consumer.next_snapshot
        return min_snapshot

    def expire(self, expire_datetime: datetime) -> None:
        """Delete consumers with modification time before expire_datetime."""
        native = self._native_manager()
        if native is not None:
            return native.expire(int(expire_datetime.timestamp() * 1000))
        consumer_dir = self._consumer_directory()
        if not self._file_io.exists(consumer_dir):
            return

        expire_timestamp = expire_datetime.timestamp()
        for status in self._file_io.list_status(consumer_dir):
            if status.base_name and status.base_name.startswith(
                    self.CONSUMER_PREFIX):
                consumer_path = f"{consumer_dir}/{status.base_name}"
                try:
                    if status.mtime and status.mtime < expire_timestamp:
                        self._file_io.delete_quietly(consumer_path)
                except Exception:
                    pass

    def list_all_ids(self) -> List[str]:
        """List all consumer IDs."""
        native = self._native_manager()
        if native is not None:
            return native.list_all_ids()
        return self._list_consumer_ids()

    def consumers(self) -> Dict[str, int]:
        """Get all consumers as a dict mapping consumer_id to next_snapshot."""
        native = self._native_manager()
        if native is not None:
            return native.list_all()
        consumer_ids = self._list_consumer_ids()
        consumers = {}
        for consumer_id in consumer_ids:
            consumer = self.consumer(consumer_id)
            if consumer:
                consumers[consumer_id] = consumer.next_snapshot
        return consumers

    def clear_consumers(
            self, including_pattern: str, excluding_pattern: Optional[str] = None
    ) -> None:
        """
        Clear consumers fully matching inclusion pattern but not exclusion pattern.

        Inclusion patterns match the entire consumer ID. Use ``job.*`` to match a prefix.
        Exclusion patterns retain prefix matching for compatibility. Use ``job$`` to
        exclude only the exact ID.

        Args:
            including_pattern: Regex pattern fully matching consumers to delete
            excluding_pattern: Optional regex pattern matching prefixes of consumers to keep
        """
        including_re = re.compile(including_pattern)
        excluding_re = (
            re.compile(excluding_pattern) if excluding_pattern else None
        )
        native = self._native_manager()
        if native is not None:
            # Rust matches both patterns in full. Preserve the Python prefix
            # exclusion and keep a literal empty inclusion from defaulting to all.
            exclude = f"(?:{excluding_pattern})(?s:.*)" if excluding_pattern else None
            return native.clear(f"(?:{including_pattern})", exclude)
        consumer_ids = self._list_consumer_ids()

        for consumer_id in consumer_ids:
            should_delete = bool(including_re.fullmatch(consumer_id))
            if excluding_re:
                should_delete = should_delete and not excluding_re.match(
                    consumer_id
                )

            if should_delete:
                self.delete_consumer(consumer_id)

    def with_branch(self, branch: Optional[str]) -> 'ConsumerManager':
        """
        Create a new ConsumerManager instance with the specified branch.

        Args:
            branch: Branch name, or None for main branch

        Returns:
            A new ConsumerManager instance with the specified branch
        """
        return ConsumerManager(self._file_io, self._table_path, branch, table=self._table)
