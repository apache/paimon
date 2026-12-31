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

"""Python codec for the sorted index metadata stored in manifests."""

import struct


def serialize(meta) -> bytes:
    result = bytearray()
    flags = 0
    for key, null_flag in ((meta.first_key, meta.FIRST_KEY_IS_NULL), (meta.last_key, meta.LAST_KEY_IS_NULL)):
        if key is None:
            flags |= null_flag
            key = b''
        result.extend(struct.pack('<I', len(key)))
        result.extend(key)
    result.extend((int(meta.has_nulls), meta.FORMAT_VERSION_WITH_NULL_FLAGS, flags))
    return bytes(result)


def deserialize(cls, data: bytes):
    offset = 0
    keys = []
    for _ in range(2):
        length, = struct.unpack_from('<I', data, offset)
        offset += 4
        keys.append(data[offset:offset + length])
        offset += length

    has_nulls, = struct.unpack_from('<B', data, offset)
    offset += 1
    first, last = keys
    if len(data) - offset >= 2:
        if data[offset] == cls.FORMAT_VERSION_WITH_NULL_FLAGS:
            flags = data[offset + 1]
            if flags & cls.FIRST_KEY_IS_NULL:
                first = None
            if flags & cls.LAST_KEY_IS_NULL:
                last = None
    elif not first and not last and has_nulls == 1:
        # Legacy files have no flags and encode a null-only range as two empty keys.
        first = last = None
    return cls(first, last, has_nulls == 1)
