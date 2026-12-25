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

from dataclasses import dataclass, field
from typing import List, Optional

from pypaimon.table.sink import BatchCommitMessage, WrittenFile

# TEXT files omit partition columns, so only the writer can disambiguate a
# null directory from an old literal value equal to partition.default-name.
NULL_TEXT_FILE_PREFIX = "data-null-"


@dataclass
class FormatTableCommitMessage(BatchCommitMessage):
    written_paths: List[str]
    file_stats: List[WrittenFile] = field(default_factory=list)
    overwrite_partition: Optional[dict] = None
    staged: bool = False
    _native_messages: Optional[list] = field(default=None, repr=False, compare=False)

    def written_files(self) -> List[WrittenFile]:
        return self.file_stats

    def is_empty(self) -> bool:
        return not self.written_paths
