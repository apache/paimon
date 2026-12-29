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

from pypaimon.table.row.blob import BlobDescriptorSerde


def contains_blob_descriptor(column):
    return any(v.is_valid and BlobDescriptorSerde.is_descriptor(v.as_py()) for v in column)


def blob_locations(column, *, allow_blob_data=False):
    try:
        values = [
            BlobDescriptorSerde.deserialize(v)
            if v is not None and (not allow_blob_data or BlobDescriptorSerde.is_descriptor(v)) else None
            for v in column.to_pylist()
        ]
    except (struct.error, UnicodeDecodeError) as e:
        raise ValueError("Invalid BlobDescriptor data") from e
    files = pa.array([v.uri if v else None for v in values], type=pa.string()).dictionary_encode()
    return pa.StructArray.from_arrays([
        files,
        pa.array([v.offset if v else None for v in values], type=pa.int64()),
        pa.array([v.length if v else None for v in values], type=pa.int64()),
    ], names=["file", "offset", "length"], mask=files.is_null())


def read_descriptors(file_io, locations, parallelism):
    ranges = [(d["file"], d["offset"], d["length"]) for d in locations.drop_null().to_pylist()]
    values = iter(file_io.read_ranges_coalesced(ranges, parallelism))
    return [next(values) if valid else None for valid in locations.is_valid().to_pylist()]
