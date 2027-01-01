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

"""Snapshot file index used to route row-id updates."""

from dataclasses import dataclass, field
from typing import Dict, List, Tuple

from pypaimon.execution.python.common import table_options as py_options
from pypaimon.manifest.schema.data_file_meta import DataFileMeta
from pypaimon.execution.python.manifest.manifest_entry import ManifestEntry
from pypaimon.execution.python.read.scanner.data_evolution_split_generator import (DataEvolutionSplitGenerator)
from pypaimon.table.source.split import DataSplit
from pypaimon.utils.range import Range


@dataclass(frozen=True)
class RowIdFileIndex:
    """Snapshot files keyed by the first row ID of each data file group."""

    snapshot_id: int
    first_row_ids: List[int]
    first_row_id_index: Dict[int, Tuple[DataSplit, List[DataFileMeta]]] = (
        field(default_factory=dict)
    )
    valid_row_id_ranges: List[Range] = field(default_factory=list)

    @classmethod
    def from_captured_plan(cls, plan) -> "RowIdFileIndex":
        groups = plan.groups()
        snapshot_id = plan.snapshot_id()
        return cls(
            snapshot_id=snapshot_id if snapshot_id is not None else -1,
            first_row_ids=[start for start, _, _ in groups],
            first_row_id_index={start: (split, split.files) for start, _, split in groups},
            valid_row_id_ranges=Range.sort_and_merge_overlap(
                [Range(start, end) for start, end, _ in groups], True, True),
        )

    @classmethod
    def from_table(cls, table) -> "RowIdFileIndex":
        """Plan the table's write snapshot and index its splits."""
        scan = table.new_read_builder().new_scan()
        plan = scan.plan(all_files=True)
        snapshot_id = plan.snapshot_id if plan.snapshot_id is not None else -1
        return cls.from_splits(snapshot_id, plan.splits())

    @classmethod
    def from_entries(
            cls, table, snapshot_id: int, entries: List[ManifestEntry]
    ) -> "RowIdFileIndex":
        """Index an already resolved snapshot entry set."""
        splits = DataEvolutionSplitGenerator(
            table,
            table.options.get(py_options.SOURCE_SPLIT_TARGET_SIZE).get_bytes(),
            table.options.get(py_options.SOURCE_SPLIT_OPEN_FILE_COST).get_bytes(),
        ).create_splits(entries)
        return cls.from_splits(snapshot_id, splits)

    @classmethod
    def from_splits(
            cls, snapshot_id: int, splits: List[DataSplit]
    ) -> "RowIdFileIndex":
        index: Dict[int, Tuple[DataSplit, List[DataFileMeta]]] = {}
        row_id_ranges: List[Range] = []
        for split in splits:
            files_with_row_id = [
                file for file in split.files if file.first_row_id is not None
            ]
            for file in files_with_row_id:
                # Dedicated column files can start inside their normal file's range.
                if DataFileMeta.is_blob_file(file.file_name) or DataFileMeta.is_vector_file(file.file_name):
                    continue
                row_range = file.row_id_range()
                row_id_ranges.append(row_range)
                target_files = [
                    target_file
                    for target_file in files_with_row_id
                    if cls._overlaps(
                        row_range, target_file.row_id_range()
                    )
                ]

                entry = index.get(file.first_row_id)
                if entry is None:
                    index[file.first_row_id] = (split, target_files)
                else:
                    existing_files = entry[1]
                    existing_names = {
                        existing.file_name for existing in existing_files
                    }
                    existing_files.extend(
                        target_file
                        for target_file in target_files
                        if target_file.file_name not in existing_names
                    )

        if row_id_ranges:
            merged = Range.sort_and_merge_overlap(row_id_ranges, True, True)
        else:
            merged = []

        return cls(
            snapshot_id=snapshot_id,
            first_row_ids=sorted(index.keys()),
            first_row_id_index=index,
            valid_row_id_ranges=merged,
        )

    @staticmethod
    def _overlaps(left: Range, right: Range) -> bool:
        return left.from_ <= right.to and right.from_ <= left.to
