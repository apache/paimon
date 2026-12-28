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

from functools import cached_property

from pypaimon.common.file_io import FileIO
from pypaimon.common.uri_reader import UriReaderFactory


class RustFileIO(FileIO):
    """Expose the Rust table or filesystem catalog's shared storage to PyPaimon."""

    def __init__(self, owner, properties):
        self._owner = owner
        self.properties = properties

    def __reduce__(self):
        # Restore through the same table as the reader, including its REST provider.
        return type(self), (self._owner, self.properties)

    @cached_property
    def _io(self):
        return self._owner.file_io()

    @cached_property
    def uri_reader_factory(self):
        return UriReaderFactory(self.properties)

    def to_filesystem_path(self, path):
        path = str(path)
        if path.startswith('file:'):
            from pypaimon.filesystem.local_file_io import LocalFileIO
            return str(LocalFileIO._to_file(path))
        return path

    def new_input_stream(self, path):
        return self._io.new_input_stream(self.to_filesystem_path(path))

    def new_output_stream(self, path):
        return self._io.new_output_stream(self.to_filesystem_path(path))

    def get_file_status(self, path):
        return self._io.get_file_status(self.to_filesystem_path(path))

    def list_status(self, path):
        return self._io.list_status(self.to_filesystem_path(path))

    def exists(self, path):
        return self._io.exists(self.to_filesystem_path(path))

    def delete(self, path, recursive=False):
        return self._io.delete(self.to_filesystem_path(path), recursive)

    def mkdirs(self, path):
        return self._io.mkdirs(self.to_filesystem_path(path))

    def rename(self, src, dst):
        return self._io.rename(self.to_filesystem_path(src), self.to_filesystem_path(dst))

    def copy_file(self, source_path, target_path, overwrite=False):
        self._io.copy_file(self.to_filesystem_path(source_path), self.to_filesystem_path(target_path), overwrite)

    def create_blob_presigned_url(self, table_root, descriptor, validity):
        return self._io.create_blob_presigned_url(str(table_root), descriptor.serialize(), validity)

    def _presign_video_clip(self, clip, validity, *, staging_prefix, internal, width, height):
        plan = clip.plan(width=width, height=height)
        video = self._io.create_video_presigned_url(
            str(clip.table_root), clip.first_frame.payload_descriptor.serialize(), plan, validity,
            staging_prefix=staging_prefix, internal=internal)
        return video.url, video.close, plan
