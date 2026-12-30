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

"""Materialize BLOB columns using a Python FileIO."""

import struct

import pyarrow as pa

from pypaimon.table.row.blob import BlobDescriptorSerde, BlobViewStruct


def video_frame_descriptors(uri, offset, length, frame_indices):
    from pypaimon.table.row.blob import VideoFrameDescriptor

    return pa.array([
        VideoFrameDescriptor(uri, offset, length, index).serialize()
        for index in frame_indices.to_pylist()
    ], type=pa.large_binary())


def contains_blob_descriptor(column):
    return any(v.is_valid and BlobDescriptorSerde.is_descriptor(v.as_py()) for v in column)


def _deserialize(value):
    try:
        return BlobDescriptorSerde.deserialize(value)
    except (struct.error, UnicodeDecodeError) as e:
        raise ValueError("Invalid BlobDescriptor data") from e


def deserialize_blob_descriptors(column):
    return _locations([_deserialize(v) if v is not None else None for v in column.to_pylist()])


def blob_locations(column):
    return _locations([_deserialize(v) if v is not None and BlobDescriptorSerde.is_descriptor(v) else None
                       for v in column.to_pylist()])


def _locations(values):
    files = pa.array([v.uri if v else None for v in values], type=pa.string()).dictionary_encode()
    return pa.StructArray.from_arrays([
        files,
        pa.array([v.offset if v else None for v in values], type=pa.int64()),
        pa.array([v.length if v else None for v in values], type=pa.int64()),
    ], names=["file", "offset", "length"], mask=files.is_null())


def read_batch(file_io, arrays, parallelism):
    values, ranges, positions = [], [], []
    for array in arrays:
        locations = pa.types.is_struct(array.type)
        for value in array.to_pylist():
            if value is None:
                values.append(None)
                continue
            if locations:
                ref = value["file"], value["offset"], value["length"]
            elif BlobViewStruct.is_blob_view_struct(value):
                raise ValueError("read_blobs does not support unresolved blob-view columns")
            elif BlobDescriptorSerde.is_descriptor(value):
                descriptor = _deserialize(value)
                ref = descriptor.uri, descriptor.offset, descriptor.length
            else:
                values.append(value)
                continue
            positions.append(len(values))
            ranges.append(ref)
            values.append(None)
    if ranges:
        for index, body in zip(positions, file_io.read_ranges_coalesced(ranges, parallelism)):
            values[index] = body
    return values
