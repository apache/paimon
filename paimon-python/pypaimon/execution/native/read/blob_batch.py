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

"""Read serialized BLOB descriptors through the table's Rust FileIO."""

from contextlib import closing

from pypaimon.table.row.blob import VideoFrameDescriptor


def read_descriptors(table, descriptors, parallelism, stream=False):
    """Rust only accepts physical descriptors. Restore nulls and input order here."""
    positions, inputs = [], []
    for position, raw in enumerate(descriptors):
        if raw is not None:
            if VideoFrameDescriptor.is_video_frame_descriptor(raw):
                raw = VideoFrameDescriptor.deserialize(raw).payload_descriptor.serialize()
            positions.append(position)
            inputs.append(raw)

    result = [None] * len(descriptors)
    if not inputs:
        return result
    native = table._native_table()
    if stream:
        with closing(native.stream_blobs(inputs, parallelism=parallelism)) as batches:
            for indices, values in batches:
                for index, value in zip(indices, values):
                    result[positions[index]] = value
    else:
        values = native.read_blobs(inputs, parallelism=parallelism)
        if len(inputs) == len(descriptors):
            return values
        for position, value in zip(positions, values):
            result[position] = value
    return result
