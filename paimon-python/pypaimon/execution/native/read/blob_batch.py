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


def read_descriptors(table, descriptors, parallelism, stream=False):
    """Restore nulls and input order after Rust resolves the payloads."""
    if not stream and descriptors and None not in descriptors:
        return table._native_table().read_blobs(descriptors, parallelism=parallelism)

    positions = [i for i, raw in enumerate(descriptors) if raw is not None]
    inputs = [descriptors[i] for i in positions]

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
        for position, value in zip(positions, native.read_blobs(inputs, parallelism=parallelism)):
            result[position] = value
    return result
