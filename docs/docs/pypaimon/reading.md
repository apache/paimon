---
title: "Batch Reads"
description: "Build a scan, select the rows and columns you need, and consume its splits."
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

# Batch Reads

Build a scan, select the rows and columns you need, and consume its splits. These examples assume you have a `table` from [Catalogs and Tables](./catalogs). Use [Streaming Reads](./streaming) to keep polling for new snapshots.

## Batch Read

### Predicate pushdown

A `ReadBuilder` is used to build reading utils and perform filter and projection pushdown.

```python
table = catalog.get_table('database_name.table_name')
read_builder = table.new_read_builder()
```

You can use `PredicateBuilder` to build filters and pushdown them by `ReadBuilder`:

```python
# Example filter: ('f0' < 3 OR 'f1' > 6) AND 'f3' = 'A'

predicate_builder = read_builder.new_predicate_builder()

predicate1 = predicate_builder.less_than('f0', 3)
predicate2 = predicate_builder.greater_than('f1', 6)
predicate3 = predicate_builder.or_predicates([predicate1, predicate2])

predicate4 = predicate_builder.equal('f3', 'A')
predicate_5 = predicate_builder.and_predicates([predicate3, predicate4])

read_builder = read_builder.with_filter(predicate_5)
```

See [Predicate](./reading#predicate) for all supported filters and building methods. Filter by `_ROW_ID`: see [Data Evolution](./data-evolution#filter-by-_row_id).

Project a MAP subkey with `with_projection()`:

```python
read_builder = read_builder.with_projection([
    'id', "attributes['subkey']"
])
```

Nested `ROW` fields use dot notation, for example
`with_projection(['profile.name'])`. MAP subkeys use bracket notation;
`with_projection(["attributes['sub.key']"])` treats `sub.key` as one literal
key. Shared-shredding MAP files prune unselected keys; other layouts read the
full MAP and extract the key.

Limitations:

- Data-evolution tables support MAP keys, but not nested ROW fields.
- Filtering a projected MAP key is not supported.
- MAP-key projection with query authorization is not supported.
- `ARRAY<ROW>` paths are not supported.
- `variant_get` projections with `not_like()` or `is_nan()` are not supported.
- `variant_get` and `try_variant_get` projections with constant predicates are not supported.

### Generate Splits

Create a scan from the read builder to get its splits.

```python
table_scan = read_builder.new_scan()
splits = table_scan.plan().splits()
```

Use the same table for planning and reading. The read builder works with
file-store, Format and Object tables. On a file-store table with `id` and
`name` columns, you can pass the plan directly to the reader.

```python
builder = table.new_read_builder().with_projection(["id", "name"])
plan = builder.new_scan().plan()
rows = builder.new_read().to_arrow(plan)
explanation = builder.explain()
print(explanation.native_planned)
```

Pass the plan directly to `to_arrow()`, `to_arrow_batch_reader()` or
`to_iterator()`. Native execution can then read and pickle the plan without
building a Python object for each split. All three methods also accept a list
of splits. Native plans are immutable, and each call to `plan.splits()` returns
a fresh list. Use `plan[:1]` to read the first split, or pass an edited list
directly to the reader.

Native scans return a `pypaimon_rust.Plan` containing read-only
`pypaimon_rust.Split` objects. Python scans return a
`pypaimon.execution.python.read.plan.Plan` with Python splits.

- For file-store tables, use `split.files()` for paths and sizes,
  `split.data_files()` for full metadata and `split.row_ranges()` for inclusive
  range pairs. A full split has no ranges. Use `split.row_count()` for selected
  or physical rows and `split.merged_row_count()` for the logical count when known.
- For Format tables, `split.files()[0]` provides the file's `path` and `file_size`.
  `split.partition()` returns the partition spec with the configured default
  name for nulls. The reader returns null values for those partitions.
- For Object tables, the split captures the directory. `split.files()` is empty
  because the reader lists objects when it runs.

Native plans preserve `plan.snapshot_id()` even when pruning removes every
split. Python plans keep the `plan.snapshot_id` attribute and their mutable
split list. Both planners support `plan, stats = builder.new_scan().scan_with_stats()`.

Use `plan.stats().to_dict()` for the Rust planning counters. The same counters
are available through `explanation.planning_counters` in
[`explain()`](#explain-scan-plan). Slicing a plan, balancing work with
`plan.split_by_size(n)` and selecting row ID groups preserve the original
planning work and snapshot. Split, file and byte totals reflect each selection.
See [Native scan planning](#native-scan-planning) for pruning and row selection.

### Read Apache Arrow

This requires `pyarrow` to be installed.

You can read all the data into a `pyarrow.Table`:

```python
table_read = read_builder.new_read()
pa_table = table_read.to_arrow(splits)
print(pa_table)

# pyarrow.Table
# f0: int32
# f1: string
# ----
# f0: [[1,2,3],[4,5,6],...]
# f1: [["a","b","c"],["d","e","f"],...]
```

You can also read data into a `pyarrow.RecordBatchReader` and iterate record batches:

```python
table_read = read_builder.new_read()
for batch in table_read.to_arrow_batch_reader(splits):
    print(batch)

# pyarrow.RecordBatch
# f0: int32
# f1: string
# ----
# f0: [1,2,3]
# f1: ["a","b","c"]
```

### Read Python Iterator

You can read the data row by row into a native Python iterator.
This is convenient for custom row-based processing logic.

```python
table_read = read_builder.new_read()
for row in table_read.to_iterator(splits):
    print(row)

# [1,2,3]
# ["a","b","c"]
```

### Read Pandas

This requires `pandas` to be installed.

You can read all the data into a `pandas.DataFrame`:

```python
table_read = read_builder.new_read()
df = table_read.to_pandas(splits)
print(df)

#    f0 f1
# 0   1  a
# 1   2  b
# 2   3  c
# 3   4  d
# ...
```

### Read DuckDB

This requires `duckdb` to be installed.

You can convert the splits into an in-memory DuckDB table and query it:

```python
table_read = read_builder.new_read()
duckdb_con = table_read.to_duckdb(splits, 'duckdb_table')

print(duckdb_con.query("SELECT * FROM duckdb_table").fetchdf())
#    f0 f1
# 0   1  a
# 1   2  b
# 2   3  c
# 3   4  d
# ...

print(duckdb_con.query("SELECT * FROM duckdb_table WHERE f0 = 1").fetchdf())
#    f0 f1
# 0   1  a
```

### Incremental Read

This API allows reading data committed between two snapshot timestamps. The steps are as follows.

- Set the option `incremental-between-timestamp` on a copied table via `table.copy({...})`. The value must
  be a string: `"startMillis,endMillis"`, where `startMillis` is exclusive and `endMillis` is inclusive.
- Use `SnapshotManager` to obtain snapshot timestamps or you can determine them by yourself.
- Read the data as above.

Example:

```python
from pypaimon import CatalogFactory

# Prepare catalog and obtain a table
catalog = CatalogFactory.create({'warehouse': '/path/to/warehouse'})
table = catalog.get_table('default.your_table_name')

# Assume the table has at least two snapshots (1 and 2)
snapshot_manager = table.snapshot_manager()
t1 = snapshot_manager.get_snapshot_by_id(1).time_millis
t2 = snapshot_manager.get_snapshot_by_id(2).time_millis

# Read records committed in (t1, t2]
table_inc = table.copy({"incremental-between-timestamp": f"{t1},{t2}"})

read_builder = table_inc.new_read_builder()
table_scan = read_builder.new_scan()
table_read = read_builder.new_read()
splits = table_scan.plan().splits()

# To Arrow
arrow_table = table_read.to_arrow(splits)

# Or to pandas
pandas_df = table_read.to_pandas(splits)
```

### Shard Read

Shard Read allows you to read data in parallel by dividing the table into multiple shards. This is useful for
distributed processing and parallel computation.

You can specify the shard index and total number of shards to read a specific portion of the data:

```python
# Prepare read builder
table = catalog.get_table('database_name.table_name')
read_builder = table.new_read_builder()
table_read = read_builder.new_read()

# Read the second shard (index 1) out of 3 total shards
splits = read_builder.new_scan().with_shard(1, 3).plan().splits()

# Read all shards and concatenate results
splits1 = read_builder.new_scan().with_shard(0, 3).plan().splits()
splits2 = read_builder.new_scan().with_shard(1, 3).plan().splits()
splits3 = read_builder.new_scan().with_shard(2, 3).plan().splits()

# Combine results from all shards

all_splits = splits1 + splits2 + splits3
pa_table = table_read.to_arrow(all_splits)
```

Example with shard read:

```python
import pyarrow as pa
from pypaimon import CatalogFactory, Schema

# Create catalog
catalog_options = {'warehouse': 'file:///path/to/warehouse'}
catalog = CatalogFactory.create(catalog_options)
catalog.create_database("default", False)
# Define schema
pa_schema = pa.schema([
    ('user_id', pa.int64()),
    ('item_id', pa.int64()),
    ('behavior', pa.string()),
    ('dt', pa.string()),
])

# Create table and write data
schema = Schema.from_pyarrow_schema(pa_schema, partition_keys=['dt'])
catalog.create_table('default.test_table', schema, False)
table = catalog.get_table('default.test_table')

# Write data in two batches
write_builder = table.new_batch_write_builder()

# First write
table_write = write_builder.new_write()
table_commit = write_builder.new_commit()
data1 = {
    'user_id': [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14],
    'item_id': [1001, 1002, 1003, 1004, 1005, 1006, 1007, 1008, 1009, 1010, 1011, 1012, 1013, 1014],
    'behavior': ['a', 'b', 'c', None, 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm'],
    'dt': ['p1', 'p1', 'p2', 'p1', 'p2', 'p1', 'p2', 'p1', 'p2', 'p1', 'p2', 'p1', 'p2', 'p1'],
}
pa_table = pa.Table.from_pydict(data1, schema=pa_schema)
table_write.write_arrow(pa_table)
table_commit.commit(table_write.prepare_commit())
table_write.close()
table_commit.close()

# Second write
table_write = write_builder.new_write()
table_commit = write_builder.new_commit()
data2 = {
    'user_id': [5, 6, 7, 8, 18],
    'item_id': [1005, 1006, 1007, 1008, 1018],
    'behavior': ['e', 'f', 'g', 'h', 'z'],
    'dt': ['p2', 'p1', 'p2', 'p2', 'p1'],
}
pa_table = pa.Table.from_pydict(data2, schema=pa_schema)
table_write.write_arrow(pa_table)
table_commit.commit(table_write.prepare_commit())
table_write.close()
table_commit.close()

# Read specific shard
read_builder = table.new_read_builder()
table_read = read_builder.new_read()

# Read shard 2 out of 3 total shards
splits = read_builder.new_scan().with_shard(2, 3).plan().splits()
shard_data = table_read.to_arrow(splits)

# Verify shard distribution by reading all shards
splits1 = read_builder.new_scan().with_shard(0, 3).plan().splits()
splits2 = read_builder.new_scan().with_shard(1, 3).plan().splits()
splits3 = read_builder.new_scan().with_shard(2, 3).plan().splits()

# Combine all shards should equal full table read
all_shards_data = pa.concat_tables([
    table_read.to_arrow(splits1),
    table_read.to_arrow(splits2),
    table_read.to_arrow(splits3),
])
full_table_data = table_read.to_arrow(read_builder.new_scan().plan().splits())
```

Key points about shard read:

- **Shard Index**: Zero-based index of the shard to read (0 to total_shards-1)
- **Total Shards**: Total number of shards to divide the data into
- **Data Distribution**: Data is distributed evenly across shards, with remainder rows going to the last shard
- **Parallel Processing**: Each shard can be processed independently for better performance
- **Consistency**: Combining all shards should produce the complete table data

### Explain Scan Plan

`ReadBuilder.explain()` returns a structured view of the scan plan without reading any data files. It is useful for understanding which splits a query will produce, how aggressively the pushdown pruned the input, and whether the resulting splits can be read on the zero-copy fast path.

```python
table = catalog.get_table('default.events')
read_builder = table.new_read_builder()
predicate_builder = read_builder.new_predicate_builder()
read_builder = read_builder.with_filter(predicate_builder.equal('dt', '2026-05-16'))
print(read_builder.explain())

# == PyPaimon Scan Plan ==
# Table:              default.events (PK, HASH_FIXED)
# Snapshot:           1  (schema 0)
# Predicate:          dt = '2026-05-16'
# Projection:         <all columns>
# Limit:              <none>
#
# Partition pruning:  12 -> 4  (pruned 8)
# Bucket pruning:     4 -> 4  (pruned 0)
# File skipping:      4 -> 4  (pruned 0)
#
# Splits:             4
#   raw-convertible:  4 / 4
#   with DV:          0 / 4
#   all-above-L0:     0 / 4
#   files/split:      min=1  max=1  avg=1.00
#   size/split:       min=2.8 KiB  p50=2.9 KiB  p95=3.0 KiB  max=3.0 KiB
#
# Files:              4
# Total size:         11.6 KiB
# Estimated rows:     20   (merged: 20)
# Level histogram:    L0=4
# Deletion files:     0
```

Pass `verbose=True` to also list every split with its partition, bucket, file count, size, level histogram, and file paths:

```python
print(read_builder.explain(verbose=True))

# ...
#
# Splits[]
#   [0] partition={'dt': '2026-05-16'} bucket=3 files=1 size=2.9 KiB rows=4 raw=True dv=False
#       levels: L0=1
#       file: /warehouse/default.db/events/dt=2026-05-16/bucket-3/data-...parquet
#   [1] partition={'dt': '2026-05-16'} bucket=2 files=1 size=2.8 KiB rows=2 raw=True dv=False
#       levels: L0=1
#       file: /warehouse/default.db/events/dt=2026-05-16/bucket-2/data-...parquet
#   ...
```

What the fields tell you:

- **Pushdown** (`Predicate` / `Projection` / `Limit`): exactly what the reader sees after `with_filter` / `with_projection` / `with_limit`.
- **Pruning funnel** (`Partition pruning` / `Bucket pruning` / `File skipping`): three `before -> after` counts that show at which stage the predicate paid off. `n/a` means the stage did not apply — for example, bucket pruning is reported for HASH_FIXED tables where every bucket key is pinned by the predicate, and for POSTPONE_BUCKET tables that skip their synthetic-bucket entries.
- **Split shape**: `raw-convertible` counts splits that can be read zero-copy (no merge, no deletion-vector apply); `with DV` counts splits whose files need a deletion vector applied; `all-above-L0` counts splits whose data lives entirely on L1+, i.e. the merge pipeline can skip the L0 buffer.
- **File aggregates**: total file size + estimated rows (with the post-merge row estimate for primary-key tables in parentheses), plus a level histogram of where the data sits.

:::info

`explain()` reads manifest metadata without opening data files. The native
planner reports counters from a regular planning pass. The Python planner
disables early bucket filtering and decodes manifests in one thread to count
splits before and after pruning. On tables where early filtering usually
skips many buckets, this can make `explain()` slower than `new_scan().plan()`.

:::

`ExplainResult` is a plain dataclass — alongside the human-readable `__str__` shown above, every field (`partition_pruning`, `bucket_pruning`, `file_skipping`, `split_count`, `splits_raw_convertible`, `level_histogram`, `splits`, ...) is addressable in Python for programmatic use.

#### CLI

The same scan plan is available from the `paimon` command line — useful for previewing pruning effects of a predicate without writing any Python:

```bash
# Whole-table scan
paimon -c paimon.yaml table explain default.events

# Push down filter / projection / limit and list every split
paimon -c paimon.yaml table explain default.events \
    --where "dt = '2026-05-16' AND id = 7" \
    --select dt,id,val \
    --limit 100 \
    --verbose

# Machine-readable output (level_histogram keys are JSON strings)
paimon -c paimon.yaml table explain default.events --format json
```

`--where` accepts the same SQL-like syntax as `paimon table read`. With `--format json`, the result is a structured dump of `ExplainResult` suitable for piping into `jq` or further processing.

## Native scan planning

The native planner applies early manifest, sidecar and LIMIT optimizations.
It applies the row limit after shard or slice selection.

### Snapshots and incremental reads

Batch scans use `scan.mode=latest` or `latest-full` for the latest complete
snapshot and `from-snapshot-full` with `scan.snapshot-id` for a selected
complete snapshot. The same modes apply to table sources in
[`merge_into`](./merge-into#native-merge-execution). The planner checks the
resolved branch before planning and supports watermark time travel.
`scan.version` resolves tags first, then snapshot IDs or `watermark-<value>`,
and uses the historical schema.

Rust plans batch windows specified by snapshot IDs, tags or timestamps.
For [timestamp windows](#incremental-read), bounds are signed 64-bit
milliseconds in Java integer syntax. Equal bounds produce an empty result.
`scan.mode=latest-delta` reads the latest delta manifest. On Data Evolution
tables, creation-time windows and latest-delta scans return only the selected
files. Missing columns read as NULL.

Range-based incremental scans skip OVERWRITE snapshots. AUTO selects physical
changelog files when a changelog producer is configured. Each split carries
the ending snapshot ID, which also supplies plan metadata. Readers preserve
physical events, including repeated primary keys and retracts across commits.
They do not merge the window into a final table state or apply endpoint
deletion vectors or global indexes.

[Continuous streaming](./streaming) has separate startup policies. Rust manages
planning and resume state for both initial and delta frames. When
`changelog-producer` is enabled, subsequent frames request Rust's explicit
`changelog` mode and read the physical changelog manifests.

### Shards, slices and row ranges

- **Ordinary append tables.** `with_shard()` and `with_slice()` select positions
  in split and file order after statistics pruning.
- **Data Evolution append tables.** The planner assigns positions before
  pruning file groups. To select inclusive row ID ranges, call
  `builder.new_scan().with_row_ranges(ranges).plan()`. The scan captures the
  endpoints when configured. A second call replaces the selection, and an
  empty list selects no rows.
- **Primary-key tables.** `with_shard()` assigns buckets, including dynamic
  and cross-partition buckets. The writer's index maintains key migration
  across partitions.

For both kinds of append tables, PyPaimon uses the Rust bindings
`TableScan.with_row_position_slice()` and `with_row_position_shard()` to
plan positional selection directly into splits. Selection precedes reader
filtering and deletion vectors, so surviving row counts can differ by shard.

For chunk shuffle, Rust plans files and deletion vectors, sizes chunks by live
row count, shuffles them using the seed and balances them across workers. Both
planners select the same chunks for the same seed. Projection preserves all
aligned column files until chunks are built. Chunk shuffle supports partition
filters, deletion vectors and timestamp-based incremental scans. Restrictions
on limits, slices, row ranges and global-index results still apply.

### Buckets and primary-key merging

Fixed-bucket pruning handles ORs of equality and IN predicates, intersects
repeated key constraints and specializes predicates per partition. It follows
Java's limit of 1,000 candidate combinations and keeps buckets when a predicate
cannot determine them. Masked fields cannot drive raw-value bucket pruning.
Ordinary batch scans of postpone-bucket tables exclude pending files in
negative buckets.

First-row batch scans exclude uncompacted level-0 files. With deletion vectors,
batch scans exclude level 0 unless `deletion-vectors.merge-on-read=true`.
When enabled, overlapping key ranges that include level 0 and require merging
stay together. Fully materialized files with deletion vectors across levels
use raw splits, including on first-row clustering tables.

Native planning can combine first-row level-0 runs and ordered materialized
files in a merge read. Files entering the merge reader must be ordered by
primary key. The reader preserves physical positions until it applies deletion
vectors and evaluates residual predicates after merging. Write scans and
incremental scans retain level 0.

### Index files and search results

Deletion-vector scans decode index manifests using their schema. An explicit
external index location takes precedence. Otherwise,
`index-file-in-data-file-dir` selects the bucket or table index directory.
Bucket paths use typed partition values and `partition.legacy-name` to match
Java formatting, including timestamp precision. Python bucket-index writes
use the same paths. Explicit paths identify external files and floating-point
partition directories whose spelling depends on the JDK version. A missing
bucket index raises an error without searching alternative directory layouts.

For scored global-index results on Data Evolution tables, Rust plans row
ranges and Python attaches scores to those ranges and reads the data.
For primary-key sorted indexes, Rust refines native batch splits while
preserving the selected snapshot and any splits that require merging.

### REST authorization and full scans

Rust evaluates authorization captured by a native plan. Standard REST query
authorization, historical and branch reads, and precomputed primary-key
global-index results use Rust planning. Rules are validated against the current
catalog schema and bound to historical field IDs and names. Older data files
can retain statistics for dropped columns. Custom Python authorization
policies require a Python catalog.

The native reader can consume Python-planned and transferred splits after
checking live REST authorization, snapshot files, deletion vectors and merge
groups. Transferred metadata never supplies a live grant. A grant incompatible
with the captured plan fails the read.

`TableScan.plan_all()` includes level 0 and every Data Evolution column file,
retains scan filters and limits, and requires unrestricted query authorization.
Writer restore, overwrite and index construction use this entry point.

## Native readers

Native reads return PyArrow batches through the Arrow C Data interface.
Rust reconstructs splits refined by Python index or shuffle logic using the
shared split contract. On Data Evolution tables with row tracking, map-style
[PyTorch datasets](./pytorch) can look up row IDs with nested projections,
aliases and row-kind output. Lookups preserve input order and repeated indices.

### Parallelism and ordering

The `parallelism` argument overrides `read.parallelism`. With neither set,
Rust uses the CPU count and caps the number of workers by the number of
independent file groups. It balances split groups by bytes and manages
bounded prefetch, the shared row limit and cancellation. The Rust reader
defaults to `ordered=False`. PyPaimon chooses the ordering for each method.

| Method | Behavior |
| --- | --- |
| `to_arrow()` | Requests `ordered=True` and emits groups in the supplied split order. |
| `to_arrow_batch_reader()` | Requests `ordered=False` and emits batches as groups become ready. |
| `to_iterator()` | Visits splits serially with one shared row limit. Yields a reusable `InternalRow` view with row kind, BLOB and VECTOR accessors. Close the iterator when stopping early. |

Both Arrow methods preserve row order within each split. Ordered parallel
reads disable background Parquet row-group prefetch so that later groups
cannot hold scheduling permits needed by earlier groups. Split workers
still read concurrently.

An unfiltered limit caps reader fan-out. Limited BLOB reads visit splits
lazily with the remaining quota before resolving payloads. The scheduler
buffers at most one batch per worker. Closing the batch reader interrupts
in-flight native reads. Reader setup, I/O and data errors propagate to the
caller.

## Parquet page-index reads

On row-tracking tables with a Parquet OffsetIndex, PyPaimon can read a
contiguous `_ROW_ID` range, including standard VARIANT columns, without
decoding the full row group. This optimization is enabled by default.
To disable it, copy the table with the following read option.

```python
table = table.copy({"parquet.filter.columnindex.enabled": "false"})
```

Unsupported reads use the normal path. Reading fewer bytes may require more
object-store requests.
See [Parquet page indexes](./writing#parquet-page-indexes) for write options.

## Predicate

| Predicate kind        | Predicate method                              |
|:----------------------|:----------------------------------------------|
| TRUE                  | PredicateBuilder.always_true()                |
| FALSE                 | PredicateBuilder.always_false()               |
| p1 and p2             | PredicateBuilder.and_predicates([p1, p2])     |
| p1 or p2              | PredicateBuilder.or_predicates([p1, p2])      |
| f = literal           | PredicateBuilder.equal(f, literal)            |
| f != literal          | PredicateBuilder.not_equal(f, literal)        |
| f \< literal           | PredicateBuilder.less_than(f, literal)        |
| f \<= literal          | PredicateBuilder.less_or_equal(f, literal)    |
| f > literal           | PredicateBuilder.greater_than(f, literal)     |
| f >= literal          | PredicateBuilder.greater_or_equal(f, literal) |
| f is null             | PredicateBuilder.is_null(f)                   |
| f is not null         | PredicateBuilder.is_not_null(f)               |
| f.startswith(literal) | PredicateBuilder.startswith(f, literal)       |
| f.endswith(literal)   | PredicateBuilder.endswith(f, literal)         |
| f.contains(literal)   | PredicateBuilder.contains(f, literal)         |
| f like literal        | PredicateBuilder.like(f, literal)             |
| f not like literal    | PredicateBuilder.not_like(f, literal)         |
| f is in [l1, l2]      | PredicateBuilder.is_in(f, [l1, l2])           |
| f is not in [l1, l2]  | PredicateBuilder.is_not_in(f, [l1, l2])       |
| lower \<= f \<= upper   | PredicateBuilder.between(f, lower, upper)     |
| f \< lower or f > upper | PredicateBuilder.not_between(f, lower, upper) |

**Limitations.**
* Vector, full-text and hybrid searches do not support constant predicates (`always_true()` and `always_false()`).
