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

"""Transport row Blob streams into the core URI copy path."""

from collections.abc import Mapping
from decimal import Decimal
from uuid import uuid4

import pyarrow as pa

from pypaimon.schema.data_types import ArrayType, MapType, PyarrowFieldParser, is_blob_file_field
from pypaimon.common.uri_reader import FileUriReader, HttpUriReader
from pypaimon.execution.native.read.row_iterator import NativeUriReader, _NativeBlobRef
from pypaimon.table.row.blob import Blob, BlobData, BlobDescriptor, BlobRef
from pypaimon.execution.common.row_input import inline_blob_value, value_for_arrow


class _BlobRowReader:
    def __init__(self, blob):
        self.blob = blob

    def new_input_stream(self, uri):
        return self.blob.new_input_stream()


class _BlobColumn:
    """Expose a single BLOB input only after Rust selects the row and column."""

    def __init__(self, rows, table, name, value):
        self.rows = rows
        self.table = table
        self.name = name
        self.value = value

    def __arrow_array__(self, type=None):
        return self.rows.to_batch(self.table, [{self.name: self.value}], [self.name]).column(0)


class NativeBlobRows:
    """Expose each Python Blob lazily, without opening or materializing it.

    The synthetic descriptors only transport live objects for this operation.
    Core copies their payloads into normal .blob records; these URIs must never
    become stored descriptors. A new reader is kept for each Blob object so
    the core cannot reuse an unrelated Python stream.
    """

    def __init__(self, file_io):
        self.file_io = file_io
        self.readers = {}
        self._consumed = set()
        self.fallback = None

    def _supports_uri(self, uri):
        # Ordinary descriptors retain the core FileIO/HTTP path. A configured
        # application factory owns other URIs and its errors must propagate.
        if uri in self.readers:
            return True
        if self.fallback is None:
            return False
        if hasattr(self.fallback, '_supports_uri'):
            return self.fallback._supports_uri(uri)
        return True

    def create(self, uri):
        if uri in self.readers:
            self._consumed.add(uri)
            return self.readers[uri]
        return self.fallback.create(uri)

    def release_consumed(self):
        """Release inputs consumed by core, retaining unplanned partition rows."""
        for uri in self._consumed:
            self.readers.pop(uri, None)
        self._consumed.clear()

    def clear(self):
        self.readers.clear()
        self._consumed.clear()

    def column(self, table, name, value):
        return _BlobColumn(self, table, name, value)

    @classmethod
    def update_encoder(cls, table):
        """Keep live BLOBs scoped to one incremental row update."""
        fields = [field for field in table.fields if is_blob_file_field(field)]
        if not fields:
            return None
        file_io, options = table.file_io, table.options

        def encode_rows(rows):
            blobs = cls(file_io)
            encode = blobs.row_encoder(options, fields)
            for row in rows:
                encode(row)
            return blobs if blobs.readers else None

        return encode_rows

    def row_encoder(self, options, fields):
        """Register live streams without consuming them. Rust builds columns in batches."""
        descriptors = options.blob_descriptor_fields()
        views = options.blob_view_fields()

        def encode(row):
            for field in fields:
                name = field.name
                if name not in row or row[name] is None:
                    continue
                if name in descriptors or name in views:
                    row[name] = inline_blob_value(row[name], name in descriptors, name in views)
                elif not isinstance(row[name], bytes):
                    row[name] = self.encode(row[name], field.type)
            return row

        return encode

    def to_batch(self, table, rows, names):
        """Transport existing row values; core owns physical input validation."""
        descriptor_fields = table.options.blob_descriptor_fields()
        view_fields = table.options.blob_view_fields()
        fields = []
        columns = []
        for name in names:
            field = table.field_dict[name]
            arrow_field = PyarrowFieldParser.from_paimon_field(field)
            inline = name in descriptor_fields or name in view_fields
            if is_blob_file_field(field) and not inline:
                if isinstance(field.type, MapType) and not table.is_primary_key_table:
                    entries = pa.struct([
                        pa.field('key', arrow_field.type.key_type),
                        arrow_field.type.item_field.with_name('value'),
                    ])
                    arrow_field = pa.field(name, pa.list_(entries), nullable=arrow_field.nullable)
                values = [self.encode(row[name], field.type) for row in rows]
                if (isinstance(field.type, MapType) and not table.is_primary_key_table
                        and pa.types.is_decimal(arrow_field.type.value_type[0].type)):
                    # Preserve arbitrary source scale. The core rounds and checks
                    # precision before serializing the declared decimal key.
                    def key_text(key):
                        if key is None:
                            return None
                        if not isinstance(key, Decimal):
                            raise ValueError('MAP<X, BLOB> DECIMAL key must be a decimal.Decimal.')
                        return format(key, 'f')
                    values = [None if value is None else [(key_text(key), item) for key, item in value]
                              for value in values]
                    entries = arrow_field.type.value_type
                    entries = pa.struct([entries[0].with_type(pa.string()), entries[1]])
                    arrow_field = arrow_field.with_type(pa.list_(entries))
            else:
                values = [value_for_arrow(inline_blob_value(
                    row[name], name in descriptor_fields, name in view_fields), field)
                    for row in rows]
            fields.append(arrow_field)
            columns.append(pa.array(values, type=arrow_field.type))
        return pa.RecordBatch.from_arrays(columns, schema=pa.schema(fields))

    def encode(self, value, data_type):
        if hasattr(value, 'as_py'):
            value = value.as_py()
        if value is None:
            return None
        if isinstance(data_type, ArrayType):
            if isinstance(value, (bytes, bytearray, str)):
                raise ValueError('ARRAY<BLOB> field value must be a list or tuple.')
            return [self.encode(item, data_type.element) for item in value]
        if isinstance(data_type, MapType):
            if isinstance(value, (bytes, bytearray, str)) or not hasattr(value, '__iter__'):
                raise ValueError('MAP<X, BLOB> field value must be a mapping or key/value pairs')
            entries = value.items() if isinstance(value, Mapping) else value
            result = []
            for entry in entries:
                if not isinstance(entry, (list, tuple)) or len(entry) != 2:
                    raise ValueError('MAP<X, BLOB> entries must be key/value pairs')
                result.append((entry[0], self.encode(entry[1], data_type.value)))
            return result
        if isinstance(value, Blob):
            if any(value is placeholder for placeholder in (
                    Blob.PLACE_HOLDER, Blob.ARRAY_PLACE_HOLDER, Blob.MAP_PLACE_HOLDER)):
                raise ValueError('Blob placeholders are reserved for unchanged rows.')
            # A literal payload with descriptor magic must stay opaque. An application
            # reader or a different storage owner must retain its own stream as well.
            if type(value) is BlobData:
                from pypaimon_rust.data import contains_blob_descriptor
                if not contains_blob_descriptor(value.data):
                    return value.data
            if type(value) in (BlobRef, _NativeBlobRef) and self.fallback is None:
                reader = value.uri_reader
                descriptor = value.to_descriptor()
                if type(descriptor) is BlobDescriptor and (
                        type(reader) is HttpUriReader or (
                            type(reader) in (FileUriReader, NativeUriReader) and reader.file_io is self.file_io)):
                    return descriptor.serialize()
            uri = 'pypaimon-blob-row://' + uuid4().hex
            self.readers[uri] = _BlobRowReader(value)
            return BlobDescriptor(uri, 0, -1).serialize()
        return value
