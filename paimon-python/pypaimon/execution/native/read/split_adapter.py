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

"""Pass native splits through and transport explicitly supplied Python splits."""

from pypaimon.table.source.split import is_native_split


def plan_split(split):
    if is_native_split(split):
        return split
    from pypaimon.common.split_serializer import serialize_split_v1
    from pypaimon_rust.datafusion import Split
    return Split.deserialize(serialize_split_v1(split))


def read_split(table, split):
    """Return a native Split with all selectors applied in the table's coordinates."""
    if is_native_split(split):
        return split

    from pypaimon.table.source.indexed_split import split_selections
    from pypaimon.table.source.sliced_split import SlicedSplit
    base, selectors = split_selections(split)
    native = plan_split(base)
    if not selectors:
        return native
    select = table._native_table().select_split
    for selector in selectors:
        if isinstance(selector, SlicedSplit):
            native = select(native, file_slices=selector.shard_file_idx_map())
        else:
            native = select(native, row_ranges=[(r.from_, r.to) for r in selector.row_ranges()])
    return native


def read_splits(table, splits):
    """Pass captured plans through and adapt explicit split lists once per read."""
    from pypaimon_rust import Plan, Split
    from pypaimon.table.source.plan import plan_splits

    if isinstance(splits, Plan):
        return splits
    splits = plan_splits(splits)
    if isinstance(splits, (list, tuple)) and all(isinstance(split, Split) for split in splits):
        return splits
    return [read_split(table, split) for split in splits]
