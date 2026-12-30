# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

from typing import List, Optional

import pyarrow as pa
from pyarrow import RecordBatch

from pypaimon.execution.python.read.reader.iface.record_batch_reader import RecordBatchReader
from pypaimon.table.row.blob import Blob


def _direct_blob_column(file_io, blobs, parallelism):
    """Fill a bounded Arrow values buffer as complete ranges arrive."""
    if len(blobs) < 64:
        return None

    from array import array
    from pypaimon.common.uri_reader import FileUriReader
    from pypaimon.execution.python.file_io import PythonFileIO, _read_ranges_coalesced
    from pypaimon.table.row.blob import BlobRef

    # Respect custom BLOB readers, range readers and scoped file systems.
    for method in (PythonFileIO.read_blobs_concurrent, PythonFileIO.read_ranges_coalesced):
        if getattr(getattr(file_io, method.__name__, None), '__func__', None) is not method:
            return None

    ranges = []
    offsets = array('q', [0])
    for blob in blobs:
        if (type(blob) is not BlobRef or not isinstance(blob.uri_reader, FileUriReader)
                or blob.uri_reader.file_io is not file_io):
            return None
        descriptor = blob.to_descriptor()
        path, start, size = descriptor.uri, descriptor.offset, descriptor.length
        if not path or start is None or start < 0 or size is None or size < 0 or size > (256 << 20) - offsets[-1]:
            return None
        ranges.append((path, start, size))
        offsets.append(offsets[-1] + size)

    # Avoid the extra bookkeeping for small batches.
    if offsets[-1] < 4 << 20:
        return None

    data = pa.allocate_buffer(offsets[-1])
    _read_ranges_coalesced(
        file_io, ranges, parallelism, *file_io._resolve_coalesce_limits(),
        max_retained_amplification=0, return_views=False, destination=(memoryview(data).cast('B'), offsets))
    return pa.Array.from_buffers(pa.large_binary(), len(blobs), [None, pa.py_buffer(offsets), data])


class DeferredBlobResolveReader(RecordBatchReader):
    """Materialize projected BLOB payloads after row filtering.

    This must remain the outermost BLOB materialization layer because adopted
    metadata still identifies the materialized columns as logical BLOB fields.
    """

    def __init__(self, inner: RecordBatchReader, file_io,
                 blob_field_names: List[str], blob_parallelism: int = 1):
        self._inner = inner
        self._file_io = file_io
        self._blob_field_names = blob_field_names
        self._blob_parallelism = max(1, blob_parallelism)
        self._adopt_metadata(inner)

    def read_arrow_batch(self) -> Optional[RecordBatch]:
        batch = self._inner.read_arrow_batch()
        if batch is None:
            return None
        self._refresh_blob_view_lookup(self._inner)

        columns = list(batch.columns)
        fields = list(batch.schema)
        changed = False
        for field_name in self._blob_field_names:
            column_index = batch.schema.get_field_index(field_name)
            if column_index < 0:
                continue
            values = batch.column(column_index).to_pylist()
            # Dedicated .blob files live on the table filesystem. Pass the
            # table FileIO so REST tokens apply. Catalog UriReaderFactory.create
            # would open an unscoped FileIO; from_file_io is unnecessary here
            # because these values are already table-local blob payloads.
            blobs = [Blob.from_bytes(value, self._file_io) for value in values]
            # One worker still benefits from range coalescing and stream reuse.
            column = _direct_blob_column(self._file_io, blobs, self._blob_parallelism)
            if column is None:
                payloads = self._file_io.read_blobs_concurrent(blobs, self._blob_parallelism)
                column = pa.array(payloads, type=pa.large_binary())
            source_field = batch.schema.field(column_index)
            columns[column_index] = column
            fields[column_index] = pa.field(
                field_name,
                pa.large_binary(),
                nullable=source_field.nullable,
                metadata=source_field.metadata,
            )
            changed = True
        if not changed:
            return batch
        return pa.RecordBatch.from_arrays(
            columns,
            schema=pa.schema(fields, metadata=batch.schema.metadata),
        )

    def close(self) -> None:
        self._inner.close()
