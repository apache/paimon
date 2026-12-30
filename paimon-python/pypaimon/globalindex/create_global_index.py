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

from collections.abc import Mapping
from typing import Dict, List, Optional, Sequence, Union

from pypaimon.common.predicate import Predicate
from pypaimon.globalindex.index_request import IndexRequest
from pypaimon.globalindex.index_types import BTREE_IDENTIFIER
from pypaimon.globalindex.vindex_options import VINDEX_IDENTIFIERS
from pypaimon.write.commit_message import CommitMessage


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
    messages = builder.build(
        execution=execution, concurrency=concurrency, ray_remote_args=ray_remote_args)
    if not messages:
        return 0

    write_builder = table.new_batch_write_builder()
    commit = write_builder.new_commit()
    try:
        commit.commit(messages)
    finally:
        commit.close()
    return sum(message._added_index_count() for message in messages)


class GlobalIndexBuilder(IndexRequest):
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
        self._user_options = dict(options or {})
        if self._index_type in VINDEX_IDENTIFIERS:
            self._user_options = _vector_procedure_options(table, self._user_options)
        if extra_fields is not None:
            if self._user_options.get("extra_fields") is not None:
                raise ValueError("Specify extra_fields only once.")
            self._user_options["extra_fields"] = (
                dict(extra_fields) if isinstance(extra_fields, Mapping) else extra_fields)

    def build(self, *, execution="local", concurrency=None, ray_remote_args=None) -> List[CommitMessage]:
        if execution not in ("local", "ray"):
            raise ValueError("execution must be 'local' or 'ray'.")
        if execution == "local" and (concurrency is not None or ray_remote_args is not None):
            raise ValueError("Ray options require execution='ray'.")
        if execution == "ray":
            from pypaimon.ray.global_index_build import validate_build_options
            concurrency, ray_remote_args = validate_build_options(concurrency, ray_remote_args)
        partition_filter = self._resolve_partition_filter()
        return build_global_index(
            self, partition_filter, execution=execution, concurrency=concurrency,
            ray_remote_args=ray_remote_args)


def _vector_procedure_options(table, options):
    # A caller can echo the effective table options. Unchanged values keep
    # their precedence as schema options, as in the Rust vector builder.
    table_values = table.options.options.to_map()
    keys = {key for key, value in table_values.items()
            if value is not None and not key.startswith(('scan.', 'incremental-'))
            and (key not in options or options[key] is not None)}
    if keys and keys <= options.keys():
        return {key: value for key, value in options.items()
                if value is None or value != table_values.get(key)}
    return options


def build_global_index(request, partition_filter, *, execution="local", concurrency=None, ray_remote_args=None):
    if partition_filter is not None:
        constant = partition_filter.constant_value()
        if constant is False:
            return []
        if constant is True:
            partition_filter = None

    return request._table._write.build_global_index(
        request, partition_filter, execution=execution, concurrency=concurrency, ray_remote_args=ray_remote_args)
