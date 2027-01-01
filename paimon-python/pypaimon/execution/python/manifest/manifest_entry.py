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

from dataclasses import dataclass, replace
from typing import NamedTuple, Optional, Tuple

from pypaimon.manifest.schema.data_file_meta import DataFileMeta
from pypaimon.table.row.generic_row import GenericRow


@dataclass
class ManifestEntry:
    kind: int
    partition: GenericRow
    bucket: int
    total_buckets: int
    file: DataFileMeta

    class Identifier(NamedTuple):
        partition: GenericRow
        bucket: int
        level: int
        file_name: str
        extra_files: Tuple[str, ...]
        embedded_index: Optional[bytes]
        external_path: Optional[str]

    def identifier(self):
        file = self.file
        return self.Identifier(self.partition, self.bucket, file.level, file.file_name,
                               tuple(file.extra_files or ()), file.embedded_index, file.external_path)

    def copy_without_stats(self) -> 'ManifestEntry':
        """Create a new ManifestEntry without value statistics."""
        return replace(self, file=self.file.copy_without_stats())

    def assign_first_row_id(self, first_row_id: int) -> 'ManifestEntry':
        """Create a new ManifestEntry with the assigned first_row_id."""
        return replace(self, file=self.file.assign_first_row_id(first_row_id))

    def assign_sequence_number(self, min_sequence_number: int, max_sequence_number: int) -> 'ManifestEntry':
        """Create a new ManifestEntry with the assigned sequence numbers."""
        return replace(self, file=self.file.assign_sequence_number(min_sequence_number, max_sequence_number))
