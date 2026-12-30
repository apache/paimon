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

"""Single-split planning for system tables."""

from dataclasses import dataclass
from typing import List, Optional

from pypaimon.table.source import TableScan
from pypaimon.manifest.schema.data_file_meta import DataFileMeta
from pypaimon.read.split import Split
from pypaimon.table.row.generic_row import GenericRow


class SystemSplit(Split):
    """One metadata read task, matching Java SingletonSplit."""

    def __init__(self, snapshot=None):
        self.snapshot = snapshot

    @property
    def row_count(self) -> int:
        return 1

    @property
    def files(self) -> List[DataFileMeta]:
        return []

    @property
    def partition(self) -> Optional[GenericRow]:
        return None

    @property
    def bucket(self) -> int:
        return -1


@dataclass
class SystemPlan:
    """System tables plan a single metadata task independently of the data backend."""

    _splits: List[SystemSplit]
    snapshot_id = None

    def splits(self) -> List[SystemSplit]:
        return self._splits

    def stats(self):
        return None


class SystemTableScan(TableScan):
    def __init__(self, base_table=None):
        self._base = base_table

    def plan(self) -> SystemPlan:
        if self._base is None:
            return SystemPlan([SystemSplit()])
        snapshot = self._base.resolve_snapshot()
        return SystemPlan([SystemSplit(snapshot)] if snapshot is not None else [])
