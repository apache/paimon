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

from pypaimon.execution.python.common import table_options as py_options
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.execution.python.read.blob_read_support import cap_blob_parallelism
from pypaimon.execution.python.read.reader.format_blob_reader import FormatBlobReader
from pypaimon.table.source.indexed_split import IndexedSplit
from pypaimon.common.read_support import MAX_TOTAL_BLOB_WORKERS
from pypaimon.table.source.split import DataSplit
from pypaimon.read.table_read import TableRead
from pypaimon.schema.data_types import AtomicType
from pypaimon.table.row.blob import Blob
from pypaimon.table.special_fields import SpecialFields


def _range_session(dataset):
    import os
    # Older pickles lack the field, and a fork can inherit the parent
    # session without its threads. Only synchronize the first read.
    session = getattr(dataset, '_io_session', None)
    pid = os.getpid()
    if session is not None and session.pid == pid:
        return session

    from pypaimon.execution.python.common import range_read_session
    with range_read_session.SESSION_INIT_LOCK:
        session = getattr(dataset, '_io_session', None)
        if session is None or session.pid != pid:
            from pypaimon.execution.python.filesystem.oss_file_io import OssFileIO
            read = getattr(dataset, 'table_read', None)
            auto_oss = (read is not None and dataset._blob_parallelism is None
                        and isinstance(read.table.file_io, OssFileIO))
            session = range_read_session.RangeReadSession(
                MAX_TOTAL_BLOB_WORKERS, auto_oss=auto_oss)
            # Publish the session only after discarding any inherited cache and in-flight loads.
            dataset._scalar_cache = None
            dataset._io_session = session
        return session


def _same_storage_schema(table, schema_id):
    """An option-only commit can advance the schema without changing any stored column."""
    from pypaimon.common.options.core_options import CoreOptions

    current = table.table_schema
    if (schema_id is None or not 0 <= schema_id < current.id
            or table.catalog_environment.rest_table_response is not None):
        return False
    previous = table.schema_manager.get_schema(schema_id)
    if (previous is None or previous.id != schema_id or previous.fields != current.fields
            or previous.partition_keys != current.partition_keys or previous.primary_keys != current.primary_keys
            or previous.highest_field_id != current.highest_field_id or previous.version != current.version):
        return False
    options = CoreOptions.from_dict(previous.options)
    return (options.data_evolution_enabled() and options.row_tracking_enabled()
            and not options.query_auth_enabled and not options.blob_descriptor_fields()
            and not options.blob_view_fields() and not options.video_frame_fields())


def _aligned_files(read, splits, name):
    # A single aligned file with unchanged physical fields needs no column
    # reconciliation. Leave masks, deletions, overlays and renames to the planner.
    files = []
    older_schemas = set()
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
                or data.schema_id != blob.schema_id
                or blob.write_cols != [name] or not data.write_cols or name in data.write_cols
                or data.first_row_id is None or data.first_row_id != blob.first_row_id
                or data.row_count != blob.row_count):
            return None
        if data.schema_id != read.table.table_schema.id:
            if data.external_path is not None or blob.external_path is not None:
                return None
            older_schemas.add(data.schema_id)
        files.append((blob, split.row_ranges()))
    # Resolve each older schema once via the table's existing schema cache.
    if any(not _same_storage_schema(read.table, schema_id) for schema_id in older_schemas):
        return None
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
    from pypaimon.execution.python.file_io import PythonFileIO

    table = read.table
    budget = session.capacity
    if session.auto_oss:
        parallelism = budget
    workers = min(budget, len(files), read._execution.read_parallelism(len(files)))

    def fetch(refs, limit):
        ids, blobs = zip(*refs)
        fetch_blobs = table.file_io.read_blobs_concurrent
        if getattr(fetch_blobs, '__func__', None) is PythonFileIO.read_blobs_concurrent:
            values = fetch_blobs(blobs, limit, _session=session)
        else:
            values = fetch_blobs(blobs, limit)
        return dict(zip(ids, values))

    def one_file(pair):
        return fetch(_references(table, name, *pair), cap_blob_parallelism(workers, parallelism))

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


def _scalar_rows(dataset, read, splits, files, key):
    from pypaimon.execution.python.read.reader.format_pyarrow_reader import (
        _DecodedRowGroupCache, _FileFormatDatasetCache)

    if len(read.read_type) > 8 or any(f.type.type not in ('INT', 'BIGINT') for f in read.read_type):
        return read.to_arrow(splits, blob_parallelism=dataset._blob_parallelism).to_pylist()

    # The range session has already reset inherited state after a fork.
    # Concurrent first requests must share a single cache and byte budget.
    if dataset._scalar_cache is None:
        from pypaimon.execution.python.common import range_read_session

        size = 8 * 1024 * 1024
        # Never widen a restricted split to read an entire file.
        whole_files = all(type(s) is DataSplit and all(f.row_count <= 8192 for f in s.files)
                          for s in dataset.splits)
        with range_read_session.SESSION_INIT_LOCK:
            if dataset._scalar_cache is None:
                dataset._scalar_cache = (_FileFormatDatasetCache(size) if whole_files
                                         else _DecodedRowGroupCache(size))

    cache = dataset._scalar_cache
    if isinstance(cache, _DecodedRowGroupCache):
        read._execution._parquet_row_group_cache = cache
        return read.to_arrow(splits, blob_parallelism=dataset._blob_parallelism).to_pylist()

    def gather(item):
        split, (file, ranges) = item
        start = file.first_row_id

        def load():
            table = read.to_arrow([split.data_split()], parallelism=1,
                                  blob_parallelism=dataset._blob_parallelism)
            if table[key].to_pylist() != list(range(start, start + file.row_count)):
                raise RuntimeError("Unexpected scalar file row order")
            return table

        table = cache.get_or_load(
            (start, file.file_name), load,
            lambda t: t.get_total_buffer_size() if hasattr(t, 'get_total_buffer_size') else t.nbytes)
        positions = [i - start for r in ranges for i in range(r.from_, r.to + 1)]
        return table.take(positions).to_pylist()

    jobs = zip(splits, files)
    if len(splits) == 1:
        return gather(next(jobs))
    workers = read._execution.read_parallelism(len(splits))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        return [row for group in pool.map(gather, jobs) for row in group]


def try_read_blob_batch(dataset, splits, row_ids):
    """Return ordered rows or None when the general merge path is required."""
    read = dataset.table_read
    parallelism = dataset._blob_parallelism
    options = read.table.options
    fields = read.read_type
    if (options.query_auth_enabled or options.get(py_options.READ_PARALLELISM) is not None
            or read._execution.output_projection is not None
            or any(not isinstance(f.type, AtomicType) for f in fields)
            or read.predicate is not None or read.limit is not None
            or options.get(CoreOptions.BLOB_AS_DESCRIPTOR) or options.blob_descriptor_fields()
            or options.blob_view_fields() or options.video_frame_fields()
            or len({f.name for f in fields}) != len(fields)):
        return None
    from pypaimon.common.read_projection import blob_field_indices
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
    session = _range_session(dataset)
    with ThreadPoolExecutor(max_workers=1) as executor:
        pending = executor.submit(_scalar_rows, dataset, id_read, splits, files, key)
        payloads = _payloads(read, files, name, parallelism or 1, session)
        records = pending.result()

    by_id = {row[key]: row for row in records}
    missing = {i for i in row_ids if i not in by_id or i not in payloads}
    if missing:
        raise RuntimeError("Paimon rows disappeared while reading TorchDataset: %s" % sorted(missing))
    from copy import deepcopy
    # Cached Python objects may be mutable. Arrow-based reads already build
    # independent Python values for every occurrence after taking rows.
    seen = set()
    rows = []
    for i in row_ids:
        row = {f.name: payloads[i] if f.name == name else by_id[i][f.name] for f in fields}
        rows.append(deepcopy(row) if i in seen else row)
        seen.add(i)
    return rows


def preload_torch_descriptors(dataset, max_bytes):
    """Store one path per managed file and one compact location per Dataset position."""
    import pyarrow as pa
    from pypaimon.common.read_projection import blob_field_indices
    from pypaimon.table.row.blob import BlobDescriptor, BlobDescriptorSerde

    read = dataset.table_read
    options = read.table.options
    fields = list(read.read_type)
    names = [f.name for f in fields]
    blobs = blob_field_indices(fields)
    if (len(blobs) != 1 or len(set(names)) != len(names)
            or read.limit is not None or read._execution.output_projection is not None
            or options.query_auth_enabled or options.get(CoreOptions.BLOB_AS_DESCRIPTOR)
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
            if end > len(dataset) or batch[key].to_pylist() != dataset._row_id_index.row_ids_at(range(start, end)):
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
    dataset._paths = tuple(paths)
    return data, name, size
