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

"""Map primary-key search positions to Python single-file splits."""

from pypaimon.table.source.indexed_split import IndexedSplit
from pypaimon.table.source.split import DataSplit
from pypaimon.utils.range import Range


def materialize_splits(source_splits, positions, snapshot_id):
    if len({_position_key(position) for position in positions}) != len(positions):
        raise ValueError("Primary-key search result contains duplicate physical positions.")

    sources = {}
    for split in source_splits:
        partition_bytes = _partition_bytes(split.partition)
        for index, data_file in enumerate(split.files):
            key = (partition_bytes, split.bucket, data_file.file_name)
            if key in sources:
                raise ValueError("Data file %s appears more than once." % data_file.file_name)
            sources[key] = (split, index, data_file)

    selected = {}
    for position in sorted(positions, key=_position_key):
        key = (position.partition_bytes, position.bucket, position.data_file_name)
        source = sources.get(key)
        if source is None:
            raise ValueError("Primary-key search position references unknown data file %s."
                             % position.data_file_name)
        if position.row_position >= source[2].row_count or position.row_position > 2147483647:
            raise ValueError("Primary-key search row position is outside data file %s."
                             % position.data_file_name)
        selected.setdefault(key, {})[position.row_position] = position.score

    for key, scores_by_position in selected.items():
        split, file_index, data_file = sources[key]
        deletion_files = None
        if split.data_deletion_files is not None:
            deletion_files = [split.data_deletion_files[file_index]]
        single = DataSplit(
            [data_file], split.partition, split.bucket, False, deletion_files,
            snapshot_id=snapshot_id)
        ordered = sorted(scores_by_position)
        yield IndexedSplit(single, Range._from_sorted(ordered),
                           [scores_by_position[position] for position in ordered])


def _partition_bytes(partition):
    from pypaimon.table.row.generic_row import GenericRowSerializer

    # Java PrimaryKeySearchPosition compares serialized BinaryRow partitions.
    # Reuse the wire encoder for both GenericRow and BinaryRow, including the
    # empty partition's arity prefix and eight-byte body.
    return bytes(GenericRowSerializer.to_bytes(partition))


def _position_key(position):
    return (position.partition_bytes, position.bucket,
            position.data_file_name, position.row_position)
