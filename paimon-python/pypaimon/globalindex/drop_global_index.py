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

"""Drop global index files from Python."""

from typing import Dict, List, Optional, Sequence, Union

from pypaimon.common.predicate import Predicate
from pypaimon.globalindex.index_request import _IndexRequest
from pypaimon.globalindex.index_types import BTREE_IDENTIFIER
from pypaimon.table.sink import BatchCommitMessage


def drop_global_index(
    table,
    index_column: Union[str, Sequence[str]],
    index_type: str = BTREE_IDENTIFIER,
    partition_filter: Optional[Predicate] = None,
    partitions: Optional[Union[Dict[str, object], Sequence[Dict[str, object]]]] = None,
    dry_run: bool = False,
) -> int:
    """Drop global index metadata for a table.

    Returns the number of matched index files. When ``dry_run`` is true, no
    commit is created.
    """

    dropper = GlobalIndexDropper(
        table,
        index_column,
        index_type=index_type,
        partition_filter=partition_filter,
        partitions=partitions,
    )
    from pypaimon.execution.common.global_index import drop_index
    return drop_index(dropper, execute=True, dry_run=dry_run)


class GlobalIndexDropper(_IndexRequest):
    """Prepare index deletions without committing them."""

    def __init__(
        self,
        table,
        index_column: Union[str, Sequence[str]],
        index_type: str = BTREE_IDENTIFIER,
        partition_filter: Optional[Predicate] = None,
        partitions: Optional[Union[Dict[str, object], Sequence[Dict[str, object]]]] = None,
    ):
        super().__init__(table, index_column, index_type, partition_filter, partitions)

    def build(self) -> List[BatchCommitMessage]:
        from pypaimon.execution.common.global_index import drop_index
        return drop_index(self)
