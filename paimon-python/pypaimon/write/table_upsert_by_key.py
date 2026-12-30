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

from pypaimon.table.table import Table
from pypaimon.table.sink import BatchCommitMessage
from pypaimon.write.commit_identifier import validate_commit_identifier


class TableUpsertByKey:
    """Upsert append-table rows using one or more user-selected key columns."""

    def __init__(self, table: Table, commit_user: str, commit_identifier: int):
        commit_identifier = validate_commit_identifier(commit_identifier)
        self.table = table
        self.commit_user = commit_user
        self.commit_identifier = commit_identifier

    def upsert(self, data, upsert_keys: List[str], update_cols: Optional[List[str]] = None) -> List[BatchCommitMessage]:
        """Update all matching rows and append unmatched keys."""
        return self.table._write.upsert(
            self, data, upsert_keys, update_cols, commit_identifier=self.commit_identifier).upsert()

    def upsert_rows(self, rows, upsert_keys: List[str],
                    update_cols: Optional[List[str]] = None) -> List[BatchCommitMessage]:
        """Backward-compatible row entry point for upsert."""
        return self.table._write.upsert(
            self, rows, upsert_keys, update_cols, commit_identifier=self.commit_identifier).upsert()
