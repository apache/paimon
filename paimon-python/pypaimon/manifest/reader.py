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


"""Read-only manifest interfaces exposed by Table."""

from abc import ABC, abstractmethod
from typing import List, Optional, TYPE_CHECKING

if TYPE_CHECKING:
    from pypaimon.manifest.index_manifest_entry import IndexManifestEntry
    from pypaimon.manifest.schema.manifest_entry import ManifestEntry
    from pypaimon.manifest.schema.manifest_file_meta import ManifestFileMeta
    from pypaimon.snapshot.snapshot import Snapshot


class ManifestListReader(ABC):
    @abstractmethod
    def read(self, manifest_list_name: str, file_size: Optional[int] = None) -> List["ManifestFileMeta"]:
        """Read a single manifest list."""

    @abstractmethod
    def read_all(self, snapshot: Optional["Snapshot"]) -> List["ManifestFileMeta"]:
        """Return the base and delta manifests in snapshot order."""


class ManifestFileReader(ABC):
    @abstractmethod
    def read(self, manifest_file_name: str, *, drop_stats: bool = True) -> List["ManifestEntry"]:
        """Read raw entries, including deletions, in file order."""

    @abstractmethod
    def read_snapshot(self, snapshot: "Snapshot", *, drop_stats: bool = True) -> List["ManifestEntry"]:
        """Read the live data files after merging the snapshot's manifest entries."""


class IndexManifestFileReader(ABC):
    @abstractmethod
    def read(self, index_manifest_name: str) -> List["IndexManifestEntry"]:
        """Read a named index manifest."""

    def read_snapshot(self, snapshot: Optional["Snapshot"]) -> List["IndexManifestEntry"]:
        if snapshot is None or not snapshot.index_manifest:
            return []
        return self.read(snapshot.index_manifest)
