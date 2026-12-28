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

import time
from datetime import timedelta

from pypaimon.common.file_io import FileIO


class TokenFileIO(FileIO):
    """Delegate Python filesystem integrations with credentials valid for the operation."""

    def file_io(self):
        return self._file_io_with_token()[0]

    def _file_io_with_token(self, minimum_validity_millis=0):
        raise NotImplementedError

    def new_output_stream(self, path: str):
        return self.file_io().new_output_stream(path)

    def delete(self, path: str, recursive: bool = False) -> bool:
        return self.file_io().delete(path, recursive)

    def mkdirs(self, path: str) -> bool:
        return self.file_io().mkdirs(path)

    def rename(self, src: str, dst: str) -> bool:
        return self.file_io().rename(src, dst)

    def copy_file(self, source_path: str, target_path: str, overwrite: bool = False):
        return self.file_io().copy_file(source_path, target_path, overwrite)

    def to_filesystem_path(self, path: str) -> str:
        return self.file_io().to_filesystem_path(path)

    def try_to_write_atomic(self, path: str, content: str) -> bool:
        return self.file_io().try_to_write_atomic(path, content)

    def _presign_video_clip(self, clip, validity, **options):
        if clip.table_root != self.path:
            raise ValueError("Table root does not match RESTTokenFileIO bound table root.")
        lifetime = int(validity.total_seconds() * 1000)
        file_io, token = self._file_io_with_token(lifetime)
        # A consumer can keep the clip open beyond the signing token's lifetime.
        result = file_io._presign_video_clip(clip, validity, cleanup_file_io=self.file_io, **options)
        if not self._has_remaining_lifetime(token, lifetime):
            result[1]()
            raise ValueError("REST credential lifetime cannot cover the requested video URL.")
        return result

    def create_blob_presigned_url(self, table_root, descriptor, validity) -> str:
        if table_root != self.path:
            raise ValueError("Table root does not match RESTTokenFileIO bound table root.")
        if not isinstance(validity, timedelta):
            raise TypeError("Blob presigned URL validity must be datetime.timedelta.")
        if validity <= timedelta(0) or validity.microseconds != 0:
            raise ValueError("Blob presigned URL validity must be positive whole seconds.")
        validity_millis = int(validity.total_seconds() * 1000)
        file_io, signing_token = self._file_io_with_token(validity_millis)
        url = file_io.create_blob_presigned_url(
            table_root, descriptor, validity)
        if self._has_remaining_lifetime(signing_token, validity_millis):
            return url

        # The first call materialized the range. Refresh and sign the cached
        # object again so the returned URL has the requested lifetime.
        file_io, signing_token = self._file_io_with_token(validity_millis)
        url = file_io.create_blob_presigned_url(
            table_root, descriptor, validity)
        if not self._has_remaining_lifetime(signing_token, validity_millis):
            raise ValueError(
                "Requested presigned URL validity exceeds the remaining "
                "REST credential lifetime after refresh.")
        return url

    def write_parquet(self, path: str, data, compression: str = 'zstd',
                      zstd_level: int = 1, **kwargs):
        return self.file_io().write_parquet(path, data, compression, zstd_level, **kwargs)

    def write_orc(self, path: str, data, compression: str = 'zstd',
                  zstd_level: int = 1, **kwargs):
        return self.file_io().write_orc(path, data, compression, zstd_level, **kwargs)

    def write_avro(self, path: str, data, avro_schema=None,
                   compression: str = 'zstd', zstd_level: int = 1, **kwargs):
        return self.file_io().write_avro(path, data, avro_schema, compression, zstd_level, **kwargs)

    @staticmethod
    def _has_remaining_lifetime(
            token, minimum_validity_millis: int) -> bool:
        return (token is None or
                token.expire_at_millis - int(time.time() * 1000)
                >= minimum_validity_millis)
