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

Native Parquet writes support ordinary append tables, primary-key tables
and Data Evolution tables. For a custom Python FileIO, open the catalog
with `native.enabled=false`. See [Installation](./installation#install-the-package).

For append tables, call `with_write_type()` before writing to select columns.
Arrow input can use the full schema or the selected columns in the specified
order. Include any columns needed for partitioning or bucket assignment.
Create a new writer to change the selection.

Call `prepare_commit()` once for a batch. For a stream, pass a signed 64-bit
integer to `prepare_commit(identifier)` and use the same identifier when
committing the messages.

On REST tables with `query-auth.enabled=true`, ordinary writes do not require
SELECT permission. Row-level updates, deletes, upserts and merges require
unrestricted SELECT on the target. A merge also requires unrestricted access
to the source table.

### Overwrite

Configure overwrite on a batch builder before creating the writer and
committer. The `dynamic-partition-overwrite` table option controls the
behavior for partitioned file-store tables. For Format tables, see
[staged writes](./python-api#batch-writes).

- Dynamic overwrite replaces only partitions present in the messages. Empty
  input leaves the table unchanged.
- Static overwrite replaces partitions matching the spec, even for empty
  input. An empty spec matches the whole table.
- Empty input truncates an unpartitioned table. Static and unpartitioned
  overwrites record a snapshot even when no files match.

Use `None` or the configured default partition name to match NULL partitions.
To truncate a table or selected partitions, call `table_commit.truncate_table()`
or `table_commit.truncate_partitions(partitions)`.

```python
# Overwrite according to the table's dynamic-partition-overwrite setting
write_builder = table.new_batch_write_builder().overwrite()

# Overwrite the partition dt=2024-01-01
write_builder = table.new_batch_write_builder().overwrite({'dt': '2024-01-01'})
```

### Handling commit failures

After `prepare_commit()` succeeds, closing the writer leaves the prepared
files in place. Pass the messages to the committer from the same builder.

:::warning Unknown commit outcome

A commit can succeed even if the client loses the response. Check the table
before retrying. Aborting deletes the prepared files. Call
`table_commit.abort(commit_messages)` only if you know the commit failed
and you will never submit those messages.

:::

For concurrent writes to OSS, check the
[conditional creation requirements](./filesystems#conditional-creation).
On REST tables with `rest.commit.lock-enabled=true`, set
`rest.commit.retry-acquire-lock=true` on the writer's table copy to acquire
a lock on retries. The usual commit retry and timeout limits apply.

### Primary-key writes

To allow NULL keys, enable [nullable primary keys](../primary-key-table/#nullable-primary-keys)
when creating the table. NULL keys compare equal for primary-key merges.
In [`merge_into`](./merge-into#merge-into), NULL join keys never match.

Choose a [bucket mode](../primary-key-table/data-distribution) before writing.

- **Dynamic buckets (`bucket=-1`)** require one writer per bucket. Omit
  `bucket-key`. If the primary key omits any partition column, use native
  execution and a single writer for the entire table. Cross-partition writes
  do not support index TTL or `sequence.field`. Initializing the cross-partition
  index requires a table without query authorization.
- **Postpone buckets (`bucket=-2`)** defer bucket assignment. Rows written
  with `new_batch_write_builder()` become visible to normal scans only after
  assignment. Native writes to pending buckets require Parquet, the deduplicate
  merge engine and no BLOB columns.

To assign buckets during a batch write, use
`new_postpone_fixed_bucket_write_builder()` with `bucket-function.type=default`.
Set `postpone.default-bucket-num` or supply a plan covering every input
partition. This example assigns a different bucket count to each date.

```python
from pypaimon.write.postpone_bucket import PostponeBucketPlan

plan = PostponeBucketPlan({("2026-10-01",): 3, ("2026-10-02",): 5})
builder = table.new_postpone_fixed_bucket_write_builder().with_bucket_plan(plan)
```

Share the plan across workers and assign each partition and bucket pair
to a single writer. Native writes with this builder do not support BLOB
columns or deletion vectors.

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
