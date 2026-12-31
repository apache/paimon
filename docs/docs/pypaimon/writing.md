---
title: "Batch Writes"
description: "Write Arrow or pandas data with an explicit write-and-commit lifecycle."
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

# Batch Writes

Write Arrow or pandas data with an explicit write-and-commit lifecycle. These examples assume you have a `table` from [Catalogs and Tables](./catalogs).

## Batch Write

A batch write has two steps: write data files, then publish them in a snapshot.
You can write multiple Arrow or pandas batches with one writer. Call
`prepare_commit()` once, pass its messages to the commit object, and close both
objects. Create a new writer for another commit.

The following example shows alternative input formats. Replace the placeholder
values with data matching your table schema; the [quick start](./quick-start)
contains a complete executable example.

```python
table = catalog.get_table('database_name.table_name')

# 1. Create table write and commit
write_builder = table.new_batch_write_builder()
table_write = write_builder.new_write()
table_commit = write_builder.new_commit()

# 2. Choose the method for your input format:
# 2.1 Write pandas.DataFrame
dataframe = ...
table_write.write_pandas(dataframe)

# 2.2 Write pyarrow.Table
pa_table = ...
table_write.write_arrow(pa_table)

# 2.3 Write pyarrow.RecordBatch
record_batch = ...
table_write.write_arrow_batch(record_batch)

# 3. Publish the written batches in one snapshot
commit_messages = table_write.prepare_commit()
table_commit.commit(commit_messages)

# 4. Close resources
table_write.close()
table_commit.close()
```

`new_batch_write_builder()` keeps postpone-bucket writes in `bucket-postpone`.
Use `new_postpone_fixed_bucket_write_builder()` to write real buckets. New
partitions are buffered until `prepare_commit()`; existing ones are incremental.
This builder currently supports `bucket-function.type=default` only.

### Commit Identity

Write builders generate a commit user by default. Use `with_commit_user()` before
creating writers, updates or committers to share an application identity across
distributed tasks or restore a stream application:

```python
write_builder = table.new_stream_write_builder().with_commit_user('application-1')
table_write = write_builder.new_write()
table_commit = write_builder.new_commit()
```

Writers and their committer must use the same identity. Use different identities
for independent applications. Batch and postpone fixed-bucket builders expose
the same method. Changing a builder affects only operations created afterward.

### Native Write and Commit

On Python 3.10+, PyPaimon defaults to Rust for supported writes and commits.
Native Parquet writes support ordinary append tables (including fixed buckets),
primary-key tables and Data Evolution tables, including top-level scalar BLOB
columns and shredded VARIANT writes and updates. A writer keeps its backend
for its lifetime. Batch overwrite and reusable stream writers retain the
builder's commit user and identifier.

Native writers and bucket routers accept chunked `pyarrow.Table` inputs
directly. They also support `RecordBatch` inputs and custom
`write_arrow_batch` hooks.

For Data Evolution commits that retain row IDs, Rust validates written field
IDs against the current schema on each snapshot attempt.
Batch and stream writers retain the same
prepare-and-commit lifecycle. Native commits also support overwrite,
`truncate_table()`, `truncate_partitions()` and commit callbacks.
Truncate records an OVERWRITE snapshot even when no files match.
Overwrite and truncate remove index metadata for the replaced partitions. Physical files remain
available to historical snapshots. Changelog-only commits also publish a snapshot.
For Parquet tables, both paths support `manifest.compression=null`, `deflate`,
`snappy`, `zstd`, `bzip2` and `xz`, including manifests retained from earlier
snapshots. Overwrite and truncate partition specs convert textual values to the
declared partition type. `None` and the configured default partition name select
NULL partitions; malformed values are rejected before publication.

Standard REST tables with `query-auth.enabled=true` can write and commit
without requesting SELECT permission. The REST server still authorizes snapshot
publication. Row filters and column masks continue to apply to explicit reads;
internal sequence-number and HASH-index restoration reads manifest metadata.
For query-authorized targets, Native row-ID updates, predicate updates/deletes,
upserts, shard updates and MERGE require an unrestricted whole-table SELECT grant
before reading target rows or evaluating assignments. A row filter, column mask
or denied grant rejects the operation; ordinary writes still require no SELECT
grant. MERGE table sources obtain their own grants independently from the target,
including historical snapshots and branches.
Query-authorized cross-partition index bootstrap remains unsupported.

Whole-partition predicate deletes can use Native on primary-key tables configured
with input changelogs. Native upserts also accept fully NULL source key columns
with a different physical type, including selected NULL dictionary values.

Native selection checks the formats used by the operation. An unused
`changelog-file.format` does not prevent Native Parquet writes when no INPUT
changelog is produced, including batch overwrite. Likewise, `vector.file.format`
does not prevent Native updates on tables without VECTOR fields. These operations
continue to write Parquet/BLOB files; an active dedicated format must still be
supported by the Native path.

The same Native selection applies to direct construction of `TableWrite`,
`BatchTableWrite`, `StreamTableWrite` and `PostponeFixedBucketBatchTableWrite`.
Their public classes, constructor signatures and Arrow/Pandas batch overrides
are preserved. An unsupported operation or a failed native write or commit raises
an error. Select `native.enabled=false` when opening the catalog or table to use
Python for the entire operation. A failed commit can already have published its
snapshot. Check its outcome before retrying.

`write_ray()` uses the shared Python coordinator and lets workers select Native
writers. For postpone fixed-bucket writes, overwrite plans use the new input
unless an explicit bucket plan was supplied.

Append `with_write_type()` preserves the selected column order. Both the full
table schema and the selected schema are accepted as Arrow input; only selected
columns are written. Selected Arrow inputs can also carry partition, hash and
configured row-kind columns used for routing and event handling. The selected
columns must retain their declared order. Named Rows bind fields by name.
Reads restore omitted partition columns from split metadata. Selected-schema
inputs must include the routing columns they need; `write_arrow(data, bucket=...)`
also accepts a bucket assigned upstream.

For append tables, configure `with_write_type()` before the first effective
write. Empty batches and ignored events do not lock the selection. Row-to-Arrow
encoding failures before execution starts also leave it configurable. After
writing, the same ordered selection can be set again, but changing its columns
or their order is rejected, including after `prepare_commit()` or idle writer
cleanup. Create a new writer to use a different write type.

Changing `with_blob_consumer()` affects newly created partition/bucket writers.
Active bucket writers retain their consumer across stream
`prepare_commit(identifier)` calls. Unaware bucket writers retire on an idle
prepare; fixed bucket writers also require a newer committed identifier from
the same commit user. A reopened bucket uses the current consumer.

Batch `prepare_commit()` accepts no arguments and can be called once. Stream
`prepare_commit(identifier)` requires an integer-like value in the signed
64-bit range. These call boundaries are the same for Python and Native writers.

Native commits support filesystem, JDBC and REST catalogs and tables
opened with `Table.from_path()`. Set `native.enabled=false` for custom Python
FileIO implementations.

### Overwrite

For file-store tables, configure overwrite on `BatchWriteBuilder` before
creating the writer and committer. `StreamWriteBuilder` does not expose
overwrite. The batch builder preserves the commit user and honors
`dynamic-partition-overwrite`. For Format tables, see
[staged writes](./python-api#batch-writes).

- Dynamic overwrite replaces only partitions present in the messages. Empty
  input leaves the table unchanged.
- Static overwrite replaces partitions matching the spec, even for empty
  input. An empty spec matches the whole table.
- An empty overwrite of an unpartitioned table truncates it. Both backends
  record an OVERWRITE snapshot for static and unpartitioned overwrite even
  when no files match.

```python
# overwrite whole table
write_builder = table.new_batch_write_builder().overwrite()

# overwrite partition 'dt=2024-01-01'
write_builder = table.new_batch_write_builder().overwrite({'dt': '2024-01-01'})
```

### Prepared files and commit messages

For file-store tables, native writers and update operations return read-only
`pypaimon_rust.CommitMessage` objects. Pass them directly to `commit()` or
`abort()`. They can also be pickled for transfer between workers. Use
`message.written_files()` for file names, row counts and sizes, or
`message.new_files_increment().new_files()` for full native file metadata.
Python execution continues to produce mutable Python commit messages.

For staged Format table writes, you can also transfer prepared messages
between workers with pickle. Call `commit()` or `abort()` on the corresponding
write builder's committer. Closing the writer alone leaves staged files
unpublished.

A successful `prepare_commit()` transfers ownership of the prepared files to
the caller. Writer `abort()` and `close()` preserve those files and can clean
up only outputs still owned by the writer. Internal failure paths also
preserve prepared files.

:::warning Unknown commit outcome

Call `commit.abort(messages)` only if the messages are known to be uncommitted
and will never be submitted. It deletes newly written data, changelog files,
sidecars and added indexes. If publication succeeded but the response was
lost, a snapshot may already reference those files.

:::

The native writer and committer exchange standard commit messages using the
Java v14 wire format. Batch append commits honor `snapshot.ignore-empty-commit`.
Stream commits publish empty checkpoints with their identifier and snapshot
properties so recovery can track progress even when no records arrive.
Neither the Python nor the native committer supports compact increments.
For concurrent writers using Python FileIO on OSS, check the
[conditional creation requirements](./filesystems#conditional-creation).

### REST commit leases

On a REST table with `rest.commit.lock-enabled=true`, enable a commit lease
for retries on the writer's table copy.

```python
retrying_table = table.copy({"rest.commit.retry-acquire-lock": "true"})
builder = retrying_table.new_batch_write_builder()
```

The first publication is optimistic. On retry, the writer acquires the lease
before refreshing the snapshot and preparing the next publication. It renews
the lease during preparation and releases it after the attempt. Busy responses
share the commit retry and timeout budgets. Use a distinct commit user per
concurrent writer. Rust handles lease acquisition for native commits.

### File locations and partition paths

Native writes honor `data-file.path-directory` and the configured
`data-file.external-paths` strategy. Existing files keep their recorded locations
when the write destinations change. Python and native readers and committers
can exchange these files, including external data files and their index sidecars.

Python and native writers use Java's escaped partition directories for data,
changelog, BLOB and row sidecar files, including external locations. Both
planners, file-range metadata, commit callbacks and explicit aborts use the same
path rules. Row sidecar reads resolve that path even when the primary file is
unavailable.

Binary partition keys use UTF-8 text and normal partition escaping in both
`partition.legacy-name` modes, matching Java. Repeated writes of the same
binary value use a stable directory.

Use `paths = table.path_factory()` to locate existing files.
`paths.bucket_path(partition, bucket)` and `paths.relative_bucket_path(partition, bucket)`
format typed partition values and escape directory names. For unescaped values,
use `table.metadata_reader().partition_spec(partition_row)`.
`paths.index_file_path(index_file)` and `paths.bucket_index_path(partition, bucket, index_file)`
honor explicit external locations.

### MAP columns with shared shredding

MAP columns configured with `fields.<name>.map.storage-layout=shared-shredding`
support native Parquet writes and Data Evolution updates, including predicate
updates and upserts. Rust applies Java's `plain`, `sequential` and `lru` column
placement policies (`lru` by default), and adapts the physical column count
between completed files. Files remain readable by the Python reader, including
literal MAP-key projections. Shared-shredding requires `none`, `lz4` or `zstd`
compression.

### Primary-key rows

For primary-key writes through the row API, `rowkind.field` takes precedence
over the object's `RowKind`. Without that option, the writer preserves the
object's event. Plain Arrow input defaults to INSERT. Both Python and native
writers apply `ignore-delete` and `ignore-update-before` before routing rows.

Set `primary-key.nullable=true` when creating a primary-key table to allow NULL
keys, including keys declared NOT NULL in the input schema. Both writers use
null-safe equality to merge NULL keys and restore their dynamic bucket
assignments across restarts. In SQL `MERGE ON`, a NULL in any join-key column
does not match another NULL.

### Dynamic and cross-partition buckets

For `bucket=-1`, routing depends on whether the primary key contains all
partition columns.

- **All partition columns in the key.** The native writer restores HASH
  indexes on restart. After reaching `dynamic-bucket.max-buckets`, it reuses
  existing buckets. Dynamic buckets use the trimmed primary key, so omit
  `bucket-key`. Give each bucket one writer owner. A HASH ADD replaces the
  complete previous index without checking a concurrent writer's baseline.
  Rewrite partitions that contain data but lack HASH indexes before
  incremental writes.
- **Cross-partition keys.** The native writer rebuilds the global index from
  live rows on startup and preserves the full primary key. Deduplicate moves
  a key by deleting its old location. First-row keeps its first partition.
  Partial-update and aggregation apply changes in the existing partition.
  Use one writer for the global key space. Index TTL, `sequence.field` and
  `bucket-key` are unsupported. This mode requires native execution because
  the Python writer does not implement cross-partition routing.

### Postpone buckets

Ordinary postpone writes (`bucket=-2`) support native Parquet deduplicate writes
without BLOB columns. Pending files retain input order, row kinds and duplicates, and
roll at a batch boundary after reaching `target-file-row-num`. Normal scans expose
only real buckets after deferred bucket assignment.

The fixed-bucket postpone builder uses native Parquet writes for deduplicate,
first-row, partial-update and aggregation when supplied with a shared bucket plan
or `postpone.default-bucket-num`. The default count is used exactly, without
rounding or applying the inference limit. Append reuses each existing partition's
bucket count. Overwrite uses the new count for overwritten partitions. Pending
files may coexist with real buckets and remain available for later assignment.

For a table partitioned by a date string, the driver can share a
`PostponeBucketPlan` with every worker. Each worker writes its own rows.
The coordinator publishes all prepared messages in one commit. The example
below uses a single writer.

```python
from pypaimon.write.postpone_bucket import PostponeBucketPlan

plan = PostponeBucketPlan({("2026-10-01",): 3, ("2026-10-02",): 5})
builder = table.new_postpone_fixed_bucket_write_builder().with_bucket_plan(plan)
writer = builder.new_write()
try:
    writer.write_arrow(arrow_table)
    messages = writer.prepare_commit()
finally:
    writer.close()
commit = builder.new_commit()
try:
    commit.commit(messages)
finally:
    commit.close()
```

All rows for one partition/bucket must have one writer owner. Python and native
committers reject overlapping owners or writes that became stale after their
baseline snapshot. Different real buckets and pending files can be appended
concurrently. Overwrite detects concurrent changes to any overwritten partition.
A shared plan must cover every input partition. A configured default does not
fill missing entries in an explicit plan. Ray workers use native routing and
writing with the driver's shared plan.

The Python planner handles local size estimation. Native writes through the
fixed-bucket postpone builder exclude BLOB and deletion-vector tables. They
do not stage, compact or automatically rescale existing partitions.

### Sparse Updates on Primary-key Tables

Create the table with `merge-engine=sparse-update`. Batch and stream writers use
`with_write_type()` to select the top-level columns in the next write. Include
primary-key and routing columns and every non-nullable column without a default.
Each writer can change the selection between writes. For other primary-key merge
engines, `with_write_type()` accepts only the full table schema.

```python
table_write.with_write_type(['id', 'city']).write_arrow(pa.table({
    'id': pa.array([1, 2], type=pa.int64()),
    'city': pa.array([None, 'Paris'], type=pa.string()),
}))
```

For an existing key, an omitted column keeps its stored value. For a new key,
an omitted column receives its scalar default or NULL. A supplied NULL sets a
nullable column to NULL, even when the column has a default.

The Python backend supports sparse updates with the Java file format. Python
writes produce level-0 files. On deletion-vector tables, set
`deletion-vectors.merge-on-read=true` to include those files before Java
compaction. Python can read changelogs produced by Java `lookup` or
`full-compaction` writers.

### Manifest Column Statistics

`metadata.stats-mode` defaults to `truncate(16)` for ordinary data files. It
records null counts and supported min/max bounds, limiting string bounds to 16
Unicode code points and binary bounds to 16 bytes. Use `full` for untruncated
bounds, `counts` for null counts alone, or `none` to disable value statistics.
These options apply when writing new files. Primary-key bounds are recorded
separately.

Use `fields.<name>.stats-mode` to override the mode for an individual column.
`metadata.stats-keep-first-n-columns` limits collection to the first N columns
of each file, with explicit column overrides taking priority.

### Parquet Page Indexes

Python Parquet writers write page indexes by default on PyArrow >= 13; older
versions omit them. Set `parquet.write-page-index.enabled=false` to disable them,
or `true` to require them. Explicit `true` on PyArrow < 13 fails before creating files.

This affects new files only, independently of
[read-side filtering](./reading#parquet-page-index-reads). When enabled,
page-level statistics move from page headers into the index. Check reader
compatibility when upgrading. PyArrow reads do not currently use these indexes.

### Manifest Merging

Python commits retain existing manifest files without merging or rewriting them,
including during commit retries. Run manifest compaction through a centralized
maintenance service, for example using the Java engines' `compact_manifest` procedure.

The table options `manifest.merge-min-count`, `manifest.merge.skip-on-write-only`,
and `write-only` do not enable manifest merging in Python.
`manifest.target-file-size` still controls the size of newly written manifest files.

### Commit Callback

You can register `CommitCallback` instances on a `TableCommit` to be notified after each successful
snapshot commit. This is useful for post-commit actions such as syncing metadata to external systems.

Implementations must be **idempotent** — a callback may be invoked more than once for the same commit
if a failure occurs right after the commit succeeds.

```python
from pypaimon.write.commit_callback import CommitCallback, CommitCallbackContext

class MyCallback(CommitCallback):
    def call(self, context: CommitCallbackContext) -> None:
        print(f"Committed snapshot {context.snapshot.id}, "
              f"{len(context.commit_entries)} entries, "
              f"identifier {context.identifier}")

    def close(self) -> None:
        pass  # release resources if needed

write_builder = table.new_batch_write_builder()
table_write = write_builder.new_write()
table_commit = write_builder.new_commit()
table_commit.add_commit_callback(MyCallback())

table_write.write_arrow(data)
table_commit.commit(table_write.prepare_commit())
table_write.close()
table_commit.close()
```

`CommitCallbackContext` provides:

| Field            | Type                | Description                              |
|------------------|---------------------|------------------------------------------|
| `snapshot`       | `Snapshot`          | The committed snapshot (id, commit_kind, time_millis, next_row_id, …) |
| `commit_entries` | `List[ManifestEntry]` | Delta manifest entries in this commit (each carries `file.first_row_id` when row-tracking is enabled) |
| `identifier`     | `int`               | Commit identifier                        |
