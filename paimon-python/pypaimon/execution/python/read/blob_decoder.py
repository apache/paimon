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

"""Decode Python row values after the reader has resolved inline BLOBs."""

from pypaimon.common.uri_reader import UriReaderFactory
from pypaimon.table.row.blob import Blob, BlobData, BlobDescriptorSerde, BlobViewStruct


class BlobDecoder:
    def __init__(self, file_io, descriptors, lookup, views=None, as_descriptor=True):
        self.file_io = file_io
        self.descriptors = descriptors or ()
        self.lookup = lookup
        self.views = views
        self.as_descriptor = as_descriptor
        self.factory = None

    def __call__(self, raw, pos):
        if (self.views is None or pos in self.views) and BlobViewStruct.is_blob_view_struct(raw):
            view = BlobViewStruct.deserialize(raw)
            if self.lookup is None:
                return Blob.from_view(view)
            if self.lookup.resolve_to_null(view):
                return None
            return self.lookup.resolve_blob(view)
        descriptor = pos in self.descriptors
        if not descriptor and not (self.as_descriptor and BlobDescriptorSerde.is_descriptor(raw)):
            return BlobData(raw)
        if self.factory is None and self.file_io is not None:
            self.factory = UriReaderFactory.from_file_io(self.file_io)
        return Blob.from_descriptor_bytes(raw, self.file_io, uri_reader_factory=self.factory)
