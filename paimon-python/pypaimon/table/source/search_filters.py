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

"""Search builder filters shared by vector, full-text and hybrid queries."""

from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.common.predicate_utils import _split_and, bind_predicate_indices, predicate_field_names


def _append(previous, parts):
    if not parts:
        return previous
    predicate = PredicateBuilder.and_predicates(parts)
    return predicate if previous is None else PredicateBuilder.and_predicates([previous, predicate])


class SearchFilters:
    """Keep partition predicates separate from data predicates as in Java search builders."""

    def with_filter(self, predicate):
        if predicate is None:
            return self
        keys = self._table.partition_keys or []
        if not keys:
            self._filter = _append(self._filter, [predicate])
            return self
        positions = {name: i for i, name in enumerate(keys)}
        partitions, data = [], []
        for part in _split_and(predicate):
            if predicate_field_names(part).issubset(positions):
                partitions.append(bind_predicate_indices(part, positions))
            else:
                data.append(part)
        self._partition_filter = _append(self._partition_filter, partitions)
        self._filter = _append(self._filter, data)
        return self

    def with_partition_filter(self, partition_filter):
        if partition_filter is None:
            return self
        keys = list(self._table.partition_keys or [])
        if not keys:
            raise ValueError("with_partition_filter called on a non-partitioned table")
        extras = predicate_field_names(partition_filter) - set(keys)
        if extras:
            raise ValueError(
                "Partition filter must reference only partition keys "
                "(%s); got non-partition field(s): %s" % (keys, sorted(extras)))
        bound = bind_predicate_indices(partition_filter, {name: i for i, name in enumerate(keys)})
        self._partition_filter = _append(self._partition_filter, [bound])
        return self
