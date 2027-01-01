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

"""Decode SDK splits only when a Python reader consumes a native plan."""

from copy import copy
from dataclasses import replace

from pypaimon.table.source.split import DataSplit, _DelegatingSplit, is_native_split


def read_split(table, split):
    # Decode only the SDK leaf. Keep selectors in the original order and never
    # change a captured split that another reader may still use.
    if isinstance(split, _DelegatingSplit):
        inner = read_split(table, split._split)
        if inner is split._split:
            return split
        wrapper = copy(split)
        wrapper._split = inner
        return wrapper
    if not is_native_split(split):
        return split
    from pypaimon.common.split_serializer import deserialize_split_v1
    return deserialize_split_v1(split.serialize(), table.partition_keys_fields, table.trimmed_primary_keys_fields)


def read_splits(table, splits):
    if hasattr(splits, 'splits'):
        splits = splits.splits()
    if isinstance(splits, (list, tuple)) and all(isinstance(split, DataSplit) for split in splits):
        return splits
    return [read_split(table, split) for split in splits]


def primary_key_plan(table, plan):
    """Retain the captured snapshot and file selections without modifying the source plan."""
    splits = plan.splits()
    if not any(is_native_split(s.data_split) for s in splits):
        return plan
    sources = [replace(s, data_split=read_split(table, s.data_split))
               if is_native_split(s.data_split) else s for s in splits]
    return type(plan)(plan.snapshot_id, sources, plan.snapshot())
