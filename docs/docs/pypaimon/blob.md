---
title: "BLOB Storage"
sidebar_position: 7
---
<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# BLOB Storage

For Paimon's Blob storage concepts (storage modes, table options, SQL usage,
Java API), see [Blob Storage](../multimodal-table/blob).

This page covers the Python API for reading and writing BLOB columns.

![A descriptor keeps a BLOB payload lazy until FileIO reads its byte range.](../../static/img/pypaimon/blob-reads.svg)

## Creating a Table

A BLOB column maps to PyArrow `large_binary()`. The table must enable
`row-tracking.enabled` and `data-evolution.enabled`.

```python
from pypaimon import CatalogFactory, Schema
import pyarrow as pa

catalog = CatalogFactory.create({'warehouse': '/tmp/paimon-warehouse'})
catalog.create_database('my_db', True)

pa_schema = pa.schema([
    ('id', pa.int32()),
    ('name', pa.string()),
    ('image', pa.large_binary()),
])
schema = Schema.from_pyarrow_schema(
    pa_schema,
    options={
        'row-tracking.enabled': 'true',
        'data-evolution.enabled': 'true',
    },
)
catalog.create_table('my_db.image_table', schema, True)
```

## Writing Blob Data

Pass raw bytes for the blob column in a PyArrow Table; pypaimon writes them
to dedicated `.blob` files automatically.

```python
table = catalog.get_table('my_db.image_table')
write_builder = table.new_batch_write_builder()
writer = write_builder.new_write()
commit = write_builder.new_commit()
try:
    with open('cat.jpg', 'rb') as f1, open('dog.jpg', 'rb') as f2:
        writer.write_arrow(pa.Table.from_pydict({
            'id': [1, 2],
            'name': ['cat', 'dog'],
            'image': [f1.read(), f2.read()],
        }, schema=pa_schema))
    commit.commit(writer.prepare_commit())
finally:
    writer.close()
    commit.close()
```

Arrow BLOB values can contain payload bytes or serialized descriptors.
Columns listed in `blob-descriptor-field` remain inline and require descriptors.
HTTP(S) references use decoded response streams, including gzip and deflate.
BLOB files roll by payload size independently of Parquet files. The native
writer also accepts Python `Blob` objects through the row API and supports
custom streams and URI readers.

For frame tables, configure `video-frame-field`. The high-level multimodal
API creates `VideoFrameDescriptor` values, packs multiple complete videos in
`.video` files, keeps frame ordinals out of the normal data file, and provides
`add_video` / `add_videos` / `replace_video` for physical video writes.
Ordinary frame-column updates and all reads continue to use the existing table
and BLOB APIs. See
[Video Frame Storage](./video#video-frame-storage).

## Reading Blob Data

### Batch reading (recommended)

Use `to_arrow_batch_reader` to read blob data in batches. When
`blob_parallelism` is omitted, Rust uses 8 concurrent BLOB range reads per active split group.
Python reads default to 1. Set
`blob_parallelism=1` explicitly to keep BLOB reads serial within each split.

Native execution that materializes BLOB payloads caps the combined range-read
concurrency at 64 per read and reduces per-group concurrency when needed. BLOB
reads with a LIMIT retain a single split group and check the row quota before
materializing output payloads. Python parallel reads reduce per-split BLOB concurrency toward a total budget of 64,
but keep at least one read per split worker: 65 split workers can therefore
issue 65 concurrent reads. This is not a hard Python request limit. These rules
apply to both `to_arrow_batch_reader` and `to_arrow`; row-by-row reading is unchanged.

Set a positive `blob_parallelism` to override the per-group default within the
backend's concurrency budget:

```python
read_builder = table.new_read_builder()
splits = read_builder.new_scan().plan().splits()
read = read_builder.new_read()

for batch in read.to_arrow_batch_reader(splits, blob_parallelism=16):
    for i in range(len(batch)):
        image_bytes = batch['image'][i].as_py()
```

Or read all data into a single Arrow Table:

```python
arrow_table = read.to_arrow(splits, blob_parallelism=16)
```

For a concurrency-limited HTTP origin, explicitly reduce BLOB concurrency.
The multimodal scan API also accepts this override:

```python
arrow_table = multimodal_table.scan().to_arrow(blob_parallelism=1)
```

This limits reads within each split; multiple active splits or independent
queries can still send requests concurrently.

### Coalesced BLOB reads

FileIO can merge nearby BLOB ranges into a single read. Set
`file-io.read-coalesce.max-gap` to control the largest gap between ranges
(default 1 MiB) and `file-io.read-coalesce.max-block` to limit the size of
a merged block (default 8 MiB). Set these options on the catalog or connection.

```python
import pypaimon.multimodal as pmm

connection = pmm.connect(options={
    "warehouse": "/tmp/warehouse",
    "file-io.read-coalesce.max-gap": "64 kb",
    "file-io.read-coalesce.max-block": "16 mb",
})
```

A single BLOB range can exceed `max-block` because FileIO never splits an
individual range to meet the limit. For automatic OSS tuning in map-style
datasets, see [PyTorch](./pytorch).

For coalesced Python range reads, the catalog option
`file-io.read-coalesce.max-lanes-per-path` limits concurrent streams per
file in one batch. The default is 16. Raise this positive integer when most
ranges target one file and the batch has spare workers. The total worker
budget still applies. More streams can reduce queueing but also increase
file opens and request costs.

### Row-by-row reading

Use `row.get_blob(pos)` to access blob columns one row at a time:

```python
for row in read.to_iterator(splits):
    blob = row.get_blob(2)
    if blob is None:
        continue
    data = blob.to_data()
```

### Streaming / partial reads

For true on-demand streaming (large blobs like videos or model weights),
set `blob-as-descriptor=true` so blob values are kept as lightweight
references instead of being materialized into memory:

```python
table = table.copy({'blob-as-descriptor': 'true'})

read_builder = table.new_read_builder()
splits = read_builder.new_scan().plan().splits()
read = read_builder.new_read()

for row in read.to_iterator(splits):
    blob = row.get_blob(2)
    if blob is None:
        continue
    with blob.new_input_stream() as stream:
        chunk = stream.read(4096)
```

Without `blob-as-descriptor=true`, blob values are materialized before
`row.get_blob(...)` returns; `new_input_stream()` then reads from
in-memory bytes, not from storage.

For data-evolution reads, PyPaimon applies user filters, row-level authorization
filters, and limits before materializing projected scalar BLOB payloads. A user
or authorization filter that references a BLOB value keeps that field eager.
Column masking is applied after payload materialization. ARRAY and MAP elements
containing BLOB values are not deferred.

## Lower-level: `Blob.from_bytes`

When you already have raw or descriptor bytes (for example from a custom
source) and want to wrap them as a `Blob`, use the factory:

```python
from pypaimon.table.row.blob import Blob

# Inline bytes → BlobData (no file_io required)
blob = Blob.from_bytes(b'hello')

# Descriptor bytes → BlobRef (lazy; requires file_io to resolve the URI)
file_io = table.file_io
blob = Blob.from_bytes(descriptor_bytes, file_io)

data = blob.to_data()
```

The factory auto-dispatches based on the bytes content (`BLOBDESC`,
`VIDEOFRM`, or blob-view magic header). This mirrors Java's
`Blob.fromBytes(...)`.

## Python BLOB index cache

Set `cache.blob-index.max-size` in catalog options to limit parsed indexes per
Python catalog. The default is `64 mb`. Use `0 b` to disable caching.
Tables and dependency reads in the same Python catalog share the cache within
each process. Native execution ignores this option.
With caching enabled, concurrent readers of the same file share one in-flight
index load. Failed loads can be retried; indexes exceeding the budget are shared
only with current waiters and are not retained.

## See Also

- [Blob Storage](../multimodal-table/blob) — concept, storage modes,
  SQL/Java API
- [Data Evolution](./data-evolution) — required for
  blob tables
- [Multimodal video frames](./video#video-frame-storage) —
  `.video` pack writing and PyTorch DataLoader decoding
