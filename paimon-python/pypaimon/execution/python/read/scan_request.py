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

"""Python file scanner inputs captured before authorization."""

from dataclasses import dataclass
from typing import Any, Optional, Tuple, Union

import pyarrow as pa

from pypaimon.common.predicate import Predicate
from pypaimon.schema.data_types import DataField


@dataclass(frozen=True)
class ScanRequest:
    """A change to the scan during authorization only affects its next plan."""

    read_predicate: Optional[Predicate] = None
    read_limit: Optional[int] = None
    partition_filter: Optional[Predicate] = None
    read_type: Optional[Tuple[DataField, ...]] = None
    shard: Optional[Tuple[int, int]] = None
    row_slice: Optional[Tuple[int, int]] = None
    chunk_shuffle: Optional[Tuple[int, int]] = None
    global_index_result: Any = None
    row_ranges: Optional[Union[Tuple[Tuple[int, int], ...], pa.Int64Array, pa.ChunkedArray]] = None
