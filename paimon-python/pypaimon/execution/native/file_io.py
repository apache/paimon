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

from pypaimon.common.file_io import FileIO, _COALESCE_VIEW_MAX_RETAINED_AMPLIFICATION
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
        return UriReaderFactory.from_file_io(self)

    def to_filesystem_path(self, path):
        path = str(path)
        if path.startswith('file:'):
            from pypaimon.common.uri_utils import local_path
            return str(local_path(path))
        return path

    def _open_blob(self, descriptor, table_root=None):
        return self._io.open_blob(descriptor.serialize())

    def _open_video(self, descriptor, cache=None):
        return self._open_blob(descriptor)

    @staticmethod
    def _blob_codec():
        from pypaimon_rust import data
        return data

    def _read_blob_batch(self, inputs, parallelism, **kwargs):
        return self._io.read_blobs(inputs, parallelism=parallelism, **kwargs)

    def read_blobs_concurrent(self, blobs, parallelism, *, _session=None):
        from pypaimon.common.uri_reader import FileUriReader, HttpUriReader
        from pypaimon.table.row.blob import BlobRef
        from pypaimon.execution.native.read.row_iterator import NativeUriReader, _NativeBlobRef

        results = [None] * len(blobs)
        groups = {}
        for index, blob in enumerate(blobs):
            if blob is None:
                continue
            if type(blob) in (BlobRef, _NativeBlobRef):
                reader = blob.uri_reader
                if type(reader) is HttpUriReader:
                    source = self
                elif type(reader) in (FileUriReader, NativeUriReader) and isinstance(reader.file_io, RustFileIO):
                    source = reader.file_io
                else:
                    results[index] = blob.to_data()
                    continue
                groups.setdefault(source, []).append((index, blob.to_descriptor().serialize()))
            else:
                # Inline data and user-defined readers own their conversion.
                results[index] = blob.to_data()
        for source, items in groups.items():
            values = source._read_blob_batch([descriptor for _, descriptor in items], parallelism)
            for (index, _), value in zip(items, values):
                results[index] = value
        return results

    def _read_arrow_ranges(self, ranges, parallelism):
        return self._io.read_ranges(ranges, parallelism=parallelism)

    def read_ranges_coalesced(self, ranges, parallelism, *, _session=None):
        return [None if view is None else bytes(view)
                for view in self.read_ranges_coalesced_views(ranges, parallelism)]

    def read_ranges_coalesced_views(self, ranges, parallelism, *,
                                    max_retained_amplification=_COALESCE_VIEW_MAX_RETAINED_AMPLIFICATION):
        items = [None if item is None or None in item else (str(item[0]), *item[1:]) for item in ranges]
        views = iter(self._io.read_ranges(
            [item for item in items if item is not None], parallelism=parallelism,
            max_retained_amplification=max_retained_amplification))
        return [next(views) if item is not None else None for item in items]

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

    def try_to_write_atomic(self, path, content):
        return self._io.try_to_write_atomic(self.to_filesystem_path(path), content)

    def rename(self, src, dst):
        return self._io.rename(self.to_filesystem_path(src), self.to_filesystem_path(dst))

    def copy_file(self, source_path, target_path, overwrite=False):
        self._io.copy_file(self.to_filesystem_path(source_path), self.to_filesystem_path(target_path), overwrite)

    def create_blob_presigned_url(self, table_root, descriptor, validity, *, endpoint=None):
        return self._io.create_blob_presigned_url(
            str(table_root), descriptor.serialize(), validity, endpoint=endpoint)

    def create_temporary_presigned_blob(self, table_root, descriptor, validity, **options):
        return self._io.create_temporary_presigned_blob(
            str(table_root), descriptor.serialize(), validity, **options)


class RustSourceFileIO:
    """Resolve each source filesystem once without using the destination's storage."""

    def __init__(self, options):
        self._options = options
        self._filesystems = {}
        self._cached = None

    @staticmethod
    def to_filesystem_path(path):
        from urllib.parse import unquote
        from pypaimon.common.uri_utils import local_path
        return str(local_path(path)) if path.startswith("file:") else unquote(path)

    def _resolve(self, path):
        from urllib.parse import urlsplit

        parts = urlsplit(path)
        key = parts.scheme, parts.netloc
        if parts.netloc and not parts.path and parts.scheme in ('s3', 's3a', 'oss', 'gs', 'gcs', 'cos', 'cosn', 'obs'):
            path = parts._replace(path='/').geturl()
        path = self.to_filesystem_path(path)
        if key not in self._filesystems:
            from pypaimon_rust import FileIO
            self._filesystems[key] = FileIO.from_path(path, options=self._options)
        return self._filesystems[key], path

    def get_file_status(self, path):
        io, path = self._resolve(path)
        return io.get_file_status(path)

    def list_status(self, path):
        io, path = self._resolve(path)
        return io.list_status(path)

    def new_input_stream(self, path):
        io, path = self._resolve(path)
        return io.new_input_stream(path)

    def new_cached_input_stream(self, path, file_size, capacity, block_size):
        if self._cached is None:
            self._cached = RustSourceFileIO({
                **self._options,
                "local-cache.enabled": "true",
                "local-cache.max-size": str(capacity),
                "local-cache.block-size": str(block_size),
                "local-cache.whitelist": "data",
            })
        io, path = self._cached._resolve(path)
        return io.new_input_stream(path, file_size=file_size)

    def close(self):
        self._cached = None
        self._filesystems.clear()
