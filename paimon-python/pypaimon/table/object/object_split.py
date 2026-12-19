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
from typing import TYPE_CHECKING, Any, Optional

from pypaimon.common.file_io import FileIO

if TYPE_CHECKING:
    from pypaimon.table.object.object_table import ObjectTable


@dataclass(frozen=True)
class ObjectSplit:
    """A single split for ObjectTable representing the entire location directory.

    ObjectTable always produces exactly one split containing the file_io
    and location. The actual file enumeration happens during the read phase.
    """

    file_io: FileIO
    location: str
    _table: Optional["ObjectTable"] = field(default=None, repr=False, compare=False)
    _native_split: Optional[Any] = field(default=None, repr=False, compare=False)
