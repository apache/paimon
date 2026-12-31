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

"""Adapt already filtered native batches to the existing InternalRow view."""

from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.uri_reader import FileUriReader, HttpUriReader
from pypaimon.common.read_projection import (
    blob_field_indices, descriptor_field_indices_for_table, vector_field_indices)
from pypaimon.table.row.blob import BlobData, BlobDescriptor, BlobDescriptorSerde, BlobRef
from pypaimon.table.row.offset_row import OffsetRow
from pypaimon.table.row.row_kind import RowKind


_ROW_KIND_BYTES = {kind.to_string(): kind.value for kind in RowKind}


class NativeUriReader(FileUriReader):
    def new_input_stream(self, uri):
        return self.file_io._open_blob(BlobDescriptor(uri, 0, -1))


class _NativeBlobRef(BlobRef):
    def new_input_stream(self):
        return self.uri_reader.file_io._open_blob(self.to_descriptor())


def native_blob_ref(table, descriptor, ref=None):
    if ref is not None:
        reader = ref.uri_reader
        supported = type(reader) is HttpUriReader or (
            type(reader) in (FileUriReader, NativeUriReader) and reader.file_io is table.file_io)
        if not supported and type(reader) is FileUriReader:
            supported = getattr(reader.file_io, '_is_plain_local', False) is True
        if not supported:
            raise NotImplementedError("Custom audio URI readers require native.enabled=false.")
    return _NativeBlobRef(NativeUriReader(table.file_io), descriptor)


def native_rows(batches, table, fields):
    from pypaimon_rust.data import iter_rows
    # Descriptor options name source fields. Match their physical identity so
    # duplicate output columns and collision suffixes keep the same accessor.
    source = table.fields
    # Native Arrow reads have already resolved descriptor columns in payload
    # mode, just as the Python row reader's BlobInlineConvertReader does.
    descriptors = table.options.get(CoreOptions.BLOB_AS_DESCRIPTOR)
    descriptor_ids = ({source[index].id for index in descriptor_field_indices_for_table(table, source)}
                      if descriptors else set())

    reader = NativeUriReader(table.file_io)

    def decode_blob(raw, descriptor):
        if descriptor or (descriptors and BlobDescriptorSerde.is_descriptor(raw)):
            return _NativeBlobRef(reader, BlobDescriptor.deserialize(raw))
        return BlobData(raw)

    row = OffsetRow(
        None, 1, len(fields), blob_decoder=decode_blob,
        blob_field_indices=blob_field_indices(fields),
        descriptor_field_indices={i for i, field in enumerate(fields) if field.id in descriptor_ids},
        vector_field_indices=vector_field_indices(fields))
    row.fields = fields
    for batch in batches:
        for values in iter_rows(batch):
            row.replace(values)
            try:
                row.set_row_kind_byte(_ROW_KIND_BYTES[values[0]])
            except KeyError:
                raise ValueError(f"Unknown row kind string: {values[0]}") from None
            yield row
