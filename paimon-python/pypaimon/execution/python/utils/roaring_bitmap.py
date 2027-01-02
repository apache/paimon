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

from pypaimon.utils.roaring_bitmap import _RoaringBitmap


class RoaringBitmap(_RoaringBitmap):
    """32-bit positions for deletion vectors and bitmap aggregates."""

    def __init__(self):
        from pyroaring import BitMap
        self._data = BitMap()

    def estimated_size_in_bytes(self) -> int:
        """Estimate the native memory retained by this decoded bitmap."""
        stats = self._data.get_statistics()
        payload = (stats["n_bytes_array_containers"] + stats["n_bytes_bitset_containers"]
                   + stats["n_bytes_run_containers"])
        # At equal payload size, sparse bitmaps used about 47.5 bytes per
        # additional container in local measurements. Round up to 48 bytes for
        # the container header, directory entry and allocation overhead.
        return payload + 48 * stats["n_containers"]
