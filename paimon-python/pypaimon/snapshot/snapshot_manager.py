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

from pypaimon.common.file_io import FileIO
from typing import Optional, TYPE_CHECKING

if TYPE_CHECKING:
    from pypaimon.execution.python.snapshot.snapshot_loader import SnapshotLoader


class SnapshotPaths:
    def __init__(
        self,
        file_io: FileIO,
        table_path: str,
        branch: Optional[str] = None,
        snapshot_loader: Optional['SnapshotLoader'] = None,
    ):
        from pypaimon.branch.branch_manager import BranchManager

        self.file_io: FileIO = file_io
        self.table_path: str = table_path.rstrip('/')
        self.branch: str = BranchManager.normalize_branch(branch)
        self.snapshot_loader: Optional['SnapshotLoader'] = snapshot_loader

        branch_root = BranchManager.branch_path(self.table_path, self.branch)
        self.snapshot_dir = f"{branch_root}/snapshot"
        self.latest_file = f"{self.snapshot_dir}/LATEST"

    def get_snapshot_path(self, snapshot_id: int) -> str:
        """Get the file path for the given snapshot ID."""
        return f"{self.snapshot_dir}/snapshot-{snapshot_id}"


def __getattr__(name):
    if name == 'SnapshotLoader':
        from pypaimon.execution.python.snapshot.snapshot_loader import SnapshotLoader
        return SnapshotLoader
    if name == 'SnapshotManager':
        from pypaimon.execution.python.snapshot_manager import SnapshotManager
        return SnapshotManager
    raise AttributeError(name)
