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

from pypaimon.read.blob_view_lookup import BlobViewLookup as SharedBlobViewLookup
from pypaimon.table.row.blob import BlobViewStruct


class BlobViewLookup(SharedBlobViewLookup):
    """Keep upstream reads on the Python backend and adapt descriptor output."""

    def __init__(self, table):
        super().__init__(table, native=False)

    def serialize_view_field_value(self, value):
        """Replace BlobViewStruct bytes with descriptor bytes for Arrow output."""
        if value is None:
            return None
        if hasattr(value, 'as_py'):
            value = value.as_py()
        if isinstance(value, str):
            value = value.encode('utf-8')
        if isinstance(value, bytearray):
            value = bytes(value)
        if not (isinstance(value, bytes) and BlobViewStruct.is_blob_view_struct(value)):
            return value
        view_struct = BlobViewStruct.deserialize(value)
        if self.resolve_to_null(view_struct):
            return None
        return self.resolve_descriptor(view_struct).serialize()
