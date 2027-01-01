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

"""Public global index build API and shared request validation."""

from typing import Dict, List, Optional, Sequence, Union

from pypaimon.common.predicate import Predicate
from pypaimon.globalindex.index_request import _IndexRequest
from pypaimon.globalindex.index_types import BTREE_IDENTIFIER
from pypaimon.table.sink import BatchCommitMessage


def create_global_index(
    table,
    index_column: Union[str, Sequence[str]],
    index_type: str = BTREE_IDENTIFIER,
    partition_filter: Optional[Predicate] = None,
    partitions: Optional[Union[Dict[str, object], Sequence[Dict[str, object]]]] = None,
    options: Optional[Dict[str, object]] = None,
    *,
    extra_fields=None,
    execution="local",
    concurrency=None,
    ray_remote_args=None,
) -> int:
    """Build and commit global index files for a table.

    ``extra_fields`` maps scalar columns to ``bitmap`` for centroid-sharded
    vector indexes. It can be a mapping or a JSON object string.
    Returns the number of index files added to the table snapshot.
    """

    builder = GlobalIndexBuilder(
        table,
        index_column,
        index_type=index_type,
        partition_filter=partition_filter,
        partitions=partitions,
        options=options,
        extra_fields=extra_fields,
    )
    from pypaimon.execution.common.global_index import build_index
    return build_index(builder, execution, concurrency, ray_remote_args, execute=True)


class GlobalIndexBuilder(_IndexRequest):
    """Build global index files with the configured execution backend."""

    def __init__(
        self,
        table,
        index_column: Union[str, Sequence[str]],
        index_type: str = BTREE_IDENTIFIER,
        partition_filter: Optional[Predicate] = None,
        partitions: Optional[Union[Dict[str, object], Sequence[Dict[str, object]]]] = None,
        options: Optional[Dict[str, object]] = None,
        *,
        extra_fields=None,
    ):
        super().__init__(table, index_column, index_type, partition_filter, partitions)
        from pypaimon.execution.common.global_index import build_options
        self._user_options = build_options(table, self._index_type, options, extra_fields)

    def build(self, *, execution="local", concurrency=None, ray_remote_args=None) -> List[BatchCommitMessage]:
        from pypaimon.execution.common.global_index import build_index
        return build_index(self, execution, concurrency, ray_remote_args, execute=False)
