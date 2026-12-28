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

from pypaimon.common.uri_reader import FileUriReader, HttpUriReader
from pypaimon.read.reader.field_indices import (
    blob_field_indices, descriptor_field_indices_for_table, vector_field_indices)
from pypaimon.table.row.blob import BlobData, BlobDescriptor, BlobDescriptorSerde, BlobRef
from pypaimon.table.row.offset_row import OffsetRow
from pypaimon.table.row.row_kind import RowKind


class NativeUriReader(FileUriReader):
    def __init__(self, table):
        super().__init__(table.file_io)
        self.table = table

    def new_input_stream(self, uri):
        return self.table._open_blob(BlobDescriptor(uri, 0, -1))


class _NativeBlobRef(BlobRef):
    def new_input_stream(self):
        return self.uri_reader.table._open_blob(self.to_descriptor())


def native_blob_ref(table, descriptor, ref=None):
    if ref is not None:
        from pypaimon.filesystem.local_file_io import LocalFileIO
        reader = ref.uri_reader
        if not (type(reader) is HttpUriReader or
                (type(reader) is NativeUriReader and reader.file_io is table.file_io) or
                (type(reader) is FileUriReader and
                 (reader.file_io is table.file_io or type(reader.file_io) is LocalFileIO))):
            raise NotImplementedError("Custom audio URI readers require native.enabled=false.")
    return _NativeBlobRef(NativeUriReader(table), descriptor)


def native_rows(batches, table, fields):
    from pypaimon_rust.data import iter_rows
    # Descriptor options name source fields. Match their physical identity so
    # duplicate output columns and collision suffixes keep the same accessor.
    source = table.fields
    # Native Arrow reads have already resolved descriptor columns in payload
    # mode, just as the Python row reader's BlobInlineConvertReader does.
    descriptors = table.options.blob_as_descriptor()
    descriptor_ids = ({source[index].id for index in descriptor_field_indices_for_table(table, source)}
                      if descriptors else set())

    reader = NativeUriReader(table)

    def decode_blob(raw, descriptor):
        if descriptor or (descriptors and BlobDescriptorSerde.is_descriptor(raw)):
            return _NativeBlobRef(reader, BlobDescriptor.deserialize(raw))
        return BlobData(raw)

    row = OffsetRow(
        None, 0, len(fields), blob_decoder=decode_blob,
        blob_field_indices=blob_field_indices(fields),
        descriptor_field_indices={i for i, field in enumerate(fields) if field.id in descriptor_ids},
        vector_field_indices=vector_field_indices(fields))
    for batch in batches:
        for values in iter_rows(batch):
            row.replace(values[1:])
            row.set_row_kind_byte(RowKind.from_string(values[0]).value)
            yield row
