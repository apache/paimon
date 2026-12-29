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

"""On-demand, position-aligned reads for a simple Data Evolution layout."""
from concurrent.futures import ThreadPoolExecutor

from pypaimon.execution.python.read.reader.format_blob_reader import FormatBlobReader
from pypaimon.globalindex.indexed_split import IndexedSplit
from pypaimon.read.split import DataSplit
from pypaimon.read.table_read import TableRead
from pypaimon.schema.data_types import AtomicType
from pypaimon.table.row.blob import Blob
from pypaimon.table.special_fields import SpecialFields


def _aligned_files(read, splits, name):
    # A single aligned file at the current schema version needs no column
    # reconciliation. Leave masks, deletions, overlays and renames to the planner.
    files = []
    for split in splits:
        if type(split) is not IndexedSplit:
            return None
        raw = split.data_split()
        if type(raw) is not DataSplit or len(raw.files) != 2 or any(raw.data_deletion_files or []):
            return None
        data, blob = raw.files
        if data.file_name.endswith('.blob'):
            data, blob = blob, data
        if (not data.file_name.endswith('.parquet') or not blob.file_name.endswith('.blob')
                or data.schema_id != read.table.table_schema.id or data.schema_id != blob.schema_id
                or blob.write_cols != [name] or not data.write_cols or name in data.write_cols
                or data.first_row_id is None or data.first_row_id != blob.first_row_id
                or data.row_count != blob.row_count):
            return None
        files.append((blob, split.row_ranges()))
    return files


def _references(table, name, file, ranges):
    ids = [i for r in ranges for i in range(r.from_, r.to + 1)]
    reader = FormatBlobReader(
        table.file_io, file.physical_path(), [name], table.fields, None, blob_as_descriptor=True,
        file_size=file.file_size, index_cache=table.catalog_environment.blob_index_cache())
    try:
        values = reader.read_values_at([i - file.first_row_id for i in ids])
        return [(i, None if v is Blob.PLACE_HOLDER else v) for i, v in zip(ids, values)]
    finally:
        reader.close()


def _payloads(read, files, name, parallelism, session):
    from pypaimon.common.file_io import FileIO

    table = read.table
    budget = session.capacity
    if session.auto_oss:
        parallelism = budget
    workers = min(budget, len(files), read._resolve_parallelism(None, len(files)))

    def fetch(refs, limit):
        ids, blobs = zip(*refs)
        fetch_blobs = table.file_io.read_blobs_concurrent
        if getattr(fetch_blobs, '__func__', None) is FileIO.read_blobs_concurrent:
            values = fetch_blobs(blobs, limit, _session=session)
        else:
            values = fetch_blobs(blobs, limit)
        return dict(zip(ids, values))

    def one_file(pair):
        return fetch(_references(table, name, *pair), read._cap_blob_parallelism(workers, parallelism))

    if workers == 1:
        if session.auto_oss and len(files) > 1:
            return fetch([ref for pair in files for ref in _references(table, name, *pair)], budget)
        return {k: v for pair in files for k, v in one_file(pair).items()}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        if parallelism < budget:
            return {k: v for part in pool.map(one_file, files) for k, v in part.items()}
        # With a full batch budget, let FileIO balance all ranges, including
        # skewed files. It enforces both the per-file cap and the global bound.
        parts = pool.map(lambda pair: _references(table, name, *pair), files)
        return fetch([ref for part in parts for ref in part], budget)


def try_read_blob_batch(dataset, splits, row_ids):
    """Return ordered rows or None when the general merge path is required."""
    read = dataset.table_read
    parallelism = dataset._blob_parallelism
    options = read.table.options
    fields = read.read_type
    if (options.query_auth_enabled or options.read_parallelism() is not None
            or read.output_projection is not None
            or any(not isinstance(f.type, AtomicType) for f in fields)
            or read.predicate is not None or read.limit is not None
            or options.blob_as_descriptor() or options.blob_descriptor_fields()
            or options.blob_view_fields() or options.video_frame_fields()
            or len({f.name for f in fields}) != len(fields)):
        return None
    from pypaimon.read.reader.field_indices import blob_field_indices
    blobs = blob_field_indices(fields)
    if len(blobs) != 1 or len(fields) < 2:
        return None
    name = fields[blobs.pop()].name
    files = _aligned_files(read, splits, name)
    if not files:
        return None
    scalar = [field for field in fields if field.name != name]
    key = SpecialFields.ROW_ID.name
    if all(field.name != key for field in scalar):
        scalar.append(SpecialFields.ROW_ID)
    id_read = TableRead(read.table, None, scalar)
    # Keep the Python scalar reader responsible for partition values, types
    # and physical row IDs. Neither side needs the other's result to start.
    with ThreadPoolExecutor(max_workers=1) as executor:
        pending = executor.submit(id_read.to_arrow, splits, blob_parallelism=parallelism)
        payloads = _payloads(read, files, name, parallelism or 1, dataset._range_session())
        records = pending.result().to_pylist()

    by_id = {row[key]: row for row in records}
    missing = {i for i in row_ids if i not in by_id or i not in payloads}
    if missing:
        raise RuntimeError("Paimon rows disappeared while reading TorchDataset: %s" % sorted(missing))
    return [{f.name: payloads[i] if f.name == name else by_id[i][f.name] for f in fields}
            for i in row_ids]


def preload_torch_descriptors(dataset, max_bytes):
    """Store one path per managed file and one compact location per Dataset position."""
    import pyarrow as pa
    from pypaimon.read.reader.field_indices import blob_field_indices
    from pypaimon.table.row.blob import BlobDescriptor, BlobDescriptorSerde

    read = dataset.table_read
    options = read.table.options
    fields = list(read.read_type)
    names = [f.name for f in fields]
    blobs = blob_field_indices(fields)
    if (len(blobs) != 1 or len(set(names)) != len(names)
            or read.limit is not None or read.output_projection is not None
            or options.query_auth_enabled or options.blob_as_descriptor()
            or set(names) & (options.blob_descriptor_fields() | options.blob_view_fields()
                             | options.video_frame_fields())
            or any(not isinstance(f.type, AtomicType) for f in fields)
            or any(type(split) is not DataSplit or split.is_streaming
                   or any(f.external_path is not None for f in split.files) for split in dataset.splits)):
        raise ValueError("cache_blob_descriptors requires unrestricted splits and one managed BLOB")
    name = names[blobs.pop()]
    key = SpecialFields.ROW_ID.name
    if key not in names:
        fields.append(SpecialFields.ROW_ID)
    descriptors = TableRead(read.table.copy({'blob-as-descriptor': 'true'}), None, fields)
    paths = {}
    pieces = []
    start = size = 0
    # Keep scan order and check the physical row IDs before trusting Dataset positions.
    with descriptors._to_managed_arrow_batch_reader(dataset.splits, parallelism=1) as stream:
        for batch in stream:
            end = start + batch.num_rows
            if end > len(dataset) or batch[key].to_pylist() != dataset._row_ids.take(range(start, end)):
                raise RuntimeError("Descriptor order differs from Dataset positions")
            start = end
            keys, offsets, lengths = [], [], []
            for raw in batch[name].to_pylist():
                if raw is None:
                    keys.append(0)
                    offsets.append(0)
                    lengths.append(0)
                    continue
                desc = BlobDescriptorSerde.deserialize(raw)
                if type(desc) is not BlobDescriptor:
                    raise ValueError("Expected a managed BLOB descriptor")
                if desc.uri not in paths:
                    paths[desc.uri] = len(paths)
                    size += len(desc.uri.encode('utf-8'))
                keys.append(paths[desc.uri])
                offsets.append(desc.offset)
                lengths.append(desc.length)
            locations = pa.StructArray.from_arrays(
                [pa.array(keys, type=pa.int32()), pa.array(offsets, type=pa.int64()),
                 pa.array(lengths, type=pa.int64())], names=['file', 'offset', 'length'],
                mask=batch[name].is_null())
            piece = pa.record_batch([locations if col == name else batch[col] for col in names], names=names)
            size += piece.nbytes
            if size > max_bytes:
                raise MemoryError("Projected metadata exceeds descriptor_cache_max_bytes")
            pieces.append(piece)
    if start != len(dataset):
        raise RuntimeError("Descriptor count differs from Dataset length")
    data = pa.Table.from_batches(pieces).combine_chunks() if pieces else pa.table({})
    return data, tuple(paths), name, size
