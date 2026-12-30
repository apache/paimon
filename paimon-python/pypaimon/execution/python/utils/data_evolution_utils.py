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

"""Utilities for data-evolution tables."""

from typing import Callable, Iterable, List, TypeVar

from pypaimon.manifest.schema.data_file_meta import DataFileMeta
from pypaimon.execution.python.utils.range_helper import RangeHelper

T = TypeVar("T")


def is_dedicated(file: DataFileMeta) -> bool:
    return DataFileMeta.is_blob_file(file.file_name) or DataFileMeta.is_vector_file(file.file_name)


def row_id_groups(files: List[DataFileMeta]) -> List[List[DataFileMeta]]:
    """Recover the independent row ranges packed into a data-evolution split."""
    groups = [[f] for f in files if f.first_row_id is None]
    tracked = [f for f in files if f.first_row_id is not None]
    groups.extend(RangeHelper(lambda f: f.non_null_row_id_range()).merge_overlapping_ranges(tracked))
    return groups


def retrieve_anchor_file(
    entries: Iterable[T],
    file_meta_func: Callable[[T], DataFileMeta] = lambda entry: entry,
) -> T:
    """Return the oldest normal file in a data-evolution row-range group."""
    anchor = None
    anchor_key = None

    for entry in entries:
        meta = file_meta_func(entry)
        if is_dedicated(meta):
            continue

        key = (meta.max_sequence_number, meta.file_name)
        if anchor_key is None or key < anchor_key:
            anchor = entry
            anchor_key = key

    if anchor is None:
        raise ValueError(
            "Data-evolution deletion vectors should have a normal anchor file "
            "in each row range group."
        )

    return anchor
