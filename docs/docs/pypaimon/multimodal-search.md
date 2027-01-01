---
title: "Vector and Full-text Search"
description: "Build indexes and retrieve candidates using vector, full-text, or hybrid queries."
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

# Vector and Full-text Search

Build indexes and retrieve candidates using vector, full-text, or hybrid queries. Start with the `docs` table from [Multimodal Tables](./multimodal-tables#create), including its `content` and `embedding` columns. Examples with additional vector or partition columns require a table with those fields.

## Prerequisites

Install [PyPaimon](./installation) on Python 3.10 or newer. The Rust backend
includes vector and full-text search. Populate the target columns before
building an index, using enough data to train the chosen index. Query vectors
must match their column dimensions.

The examples use `docs` for the table and `pm` for `pypaimon.multimodal`.

## Create Index

Use `create_index` to create the global indexes used by search APIs. The
`index_type` argument is required; the multimodal API does not choose a default
index implementation. Use `full-text` for full-text indexes.

```python
docs.create_index("embedding", index_type="ivf-flat")
docs.create_index("content", index_type="full-text")
```

### Creating and dropping global indexes

With the [Python API](./python-api), call `create_global_index()` or
`drop_global_index()` on a fresh table from the target branch. Both methods
return a file count. Use `drop_global_index(..., dry_run=True)` to preview
the number of files affected. Both operations require the latest snapshot
and reject pinned views, time travel and incremental scans, even for a dry run.

An exact column name takes precedence over comma-separated shorthand.
If your schema contains a column named `a,b`, use `"a,b"` for that column
and `["a", "b"]` for the composite BTree index on `a` and `b` in native
execution. A list contains literal names in index order. Empty, duplicate
and non-string entries raise `ValueError`. For `fm`, `multivalue` and `rtree`,
pass exactly one column. Multiple columns raise `ValueError` even when
`partitions=[]` or `dry_run=True` would skip the commit.

| Selection | Effect on create and drop |
| --- | --- |
| Omit both selection arguments | All partitions |
| `partitions={"region": "us"}` or a list of such dictionaries | Matching partitions |
| `partitions={"region": None}` or `partitions={"region": pa.scalar(None)}` | Partitions with a null region |
| `partitions=[]` | No files, no commit and a count of zero |
| `partition_filter=predicate` | Partitions matching a predicate on partition columns |
| An empty dictionary, a dictionary in `partition_filter`, or both arguments together | `ValueError` |

For an explicit predicate, use `builder.is_null("region")`. Equality to null
never matches.

On a Data Evolution table, an update to an indexed column in the rows being
indexed can cause a source conflict at commit. Rebuild the index from the
latest snapshot. An unrelated append can still commit alongside the build.

Python checks each updated partition against the indexes in the snapshot
used for each commit attempt. It matches physical field IDs, even when the
committer loaded the table before a worker's column was added or renamed.
If a concurrent build indexes an updated column, the default `THROW_ERROR`
action rejects the update.
`DROP_PARTITION_INDEX` removes the affected indexes in the same commit as
the update. Other partitions keep their indexes.

After changing an indexed column's type, reload the table and repeat
`table.create_global_index(column, index_type)`. A change in decimal scale,
for example, changes the stored keys. Python rejects a stale Bitmap or BTree
build if the key changed before planning or publication. A column rename
that preserves the ID and type is safe.

Python excludes incompatible ranges from lookup and coverage. It also
skips older Python indexes that record only a scan snapshot or an unknown
build schema ID. After schema evolution this applies to files without
source metadata as well. A Python rebuild replaces these files atomically.
Use `global-index.search-mode=full` for complete results during the rebuild.
Identical duplicate entries in older manifests count as one file for
lookup, replacement and removal.

When upgrading a deployment that shares Bitmap indexes between Python and
Native, upgrade Python readers before Python writers. New Python writers
order dictionary keys by column type, as Native does. Updated Python readers
can also read older byte-ordered dictionaries. Native can skip an older
Bitmap index if its build schema is unknown. Rebuild those indexes with the
updated Python writer to enable indexed lookups.

Older Python writers truncated timestamps with more than six fractional
digits to microseconds. Rebuild Python-created Bitmap and BTree
indexes on those columns before using them with Native. In particular, an
older BTree can miss rows when two keys differ by less than a microsecond.
During migration, set `global-index.enabled` to `false` for affected reads.

A vector column uses one distance metric across partitions. When a partition
filter selects only unindexed rows, Python uses the metric recorded for
that column in the scan snapshot. It does not search the excluded partitions.

### Centroid shards and Bitmap filters

On a Parquet Data Evolution append table, set `ivf-flat.sharding=centroid`
and use `extra_fields` to create Bitmap indexes for scalar filters.
Each row-ID range must contain at least one non-null vector.
You can filter on equality, `IN`, null checks and their `AND` and `OR` combinations.
Building with `extra_fields` requires `global-index.column-update-action` to
be `THROW_ERROR` (the default) or `DROP_PARTITION_INDEX`.

```python
docs.create_index(
    "embedding", index_type="ivf-flat",
    options={"ivf-flat.sharding": "centroid", "ivf-flat.centroid.nlist": "16"},
    extra_fields={"category": "bitmap"},
)
neighbors = docs.search([0.1, 0.2, 0.3], column="embedding",
                        pre_filter="category = 'lake'").limit(10).to_arrow()
```

To drop this index, call `docs.raw_table.drop_global_index("embedding", "ivf-flat")`.
The scalar filters in `extra_fields` are dropped with the vector index.

Centroid indexes require native execution on a local filesystem or a supported
REST table. Without a matching scalar index, the filter applies only to the
candidates returned by the vector search.
See the [Centroid Vector Index guide](../multimodal-table/global-index/centroid-vector)
for probe options and rebuild behavior.

### Build vector indexes with Ray

Pass `execution="ray"` to distribute native vector-index shards across Ray
workers. BTree, Bitmap and full-text builds still use local execution.

```python
docs.create_index(
    "embedding", index_type="ivf-flat",
    options={"global-index.row-count-per-shard": "1000000"},
    execution="ray", concurrency=4, ray_remote_args={"num_cpus": 1},
)
```

Range builds skip indexed rows. Centroid builds replace indexes in the selected
partitions. Set `concurrency` to limit parallel Ray tasks and
`global-index.build.parallelism` for local builds.

Install the same dependencies on every worker and use shared storage.
Keep the source snapshot available until the build commits. Leave task retries
disabled (`max_retries=0` and `retry_exceptions=False`). A failed build can
leave uncommitted files for orphan-file cleanup.

## Search

Use `search` for one vector query or one full-text query.

If the table has exactly one vector column, `column` can be omitted for vector
search. A string query is shorthand for a full-text match query when the table
has exactly one text column. To target a specific text column, pass `column`.

Use `pre_filter` to prune search candidates before ranking. Use `where()` to
filter the rows read from the search result. Both `pre_filter` and `where()`
accept SQL-like predicate strings. On data-evolution tables, full-text
`pre_filter` supports ordinary data columns as well as partition columns.
For primary-key full-text search, only partition predicates are supported.

All full-text search modes require a full-text index, including `full` and
`detail`. Filtering on data columns can scan all candidate rows.
See [full-text filtering and scoring](../multimodal-table/global-index/full-text#row-filters).

For data-evolution vector search, a scalar index may return candidates rather than exact
matches, for example for BTree string-prefix or substring predicates, or when
part of a conjunction is unsupported. Such index candidates are excluded with
a warning by default, so the result can contain fewer than the requested rows.
Set the table option `global-index.filter.refine-from-data=true` to verify those
candidates before vector top-k selection. This reads the filter columns at the
search snapshot and may scan every candidate row; exact index matches need no
extra read. This applies to single and batch vector queries, locally and on Ray.

Each execution of `search`, `search_vectors`, or `search_hybrid` reads one
snapshot across candidate search, filtering, reranking, and result lookup.
Concurrent commits become visible on the next execution, including when reusing
the same query object. Explicit snapshot, tag, and timestamp selectors are
honored. All routes in a hybrid search and all vectors in a batch share that
execution's snapshot. Keep the snapshot's data files available for the duration
of the query; capturing a read view does not prevent snapshot expiration.

```python
neighbors = (
    docs.search(
        [0.1, 0.2, 0.3],
        column="embedding",
        pre_filter="category = 'lake'",
    )
    .limit(10)
    .to_arrow()
)

matches = (
    docs.search("paimon vector", column="content", pre_filter="category = 'lake'")
    .limit(10)
    .to_pandas()
)
```

```python
matches = (
    docs.search(
        '{"match":{"query":"paimon vector","operator":"And"}}',
        column="content",
    )
    .limit(10)
    .to_list()
)
```

## Training from Search Results

On data-evolution tables, search queries can call `to_torch()` to train on their
matching rows, or `to_contiguous_window_dataset()` to use those rows as training
anchors. Both capture one snapshot for search, post-filtering, and subsequent
training reads. Window history and future frames come from the full snapshot
context, optionally restricted with `context_filter`; search filters and top-k
only select anchors. Batch vector search returns one Dataset per input query.

See [search hits as training samples and window anchors](pytorch#search-hits-as-training-samples-and-window-anchors)
for examples, ordering, projection, and snapshot retention requirements.

## Scores and Result Ordering

On data-evolution tables, use `with_score()` to append a `float64` relevance
column and `order_by_score()` to sort by descending score, with ascending
`_ROW_ID` for ties. Both methods are optional: `with_score()` alone preserves
the existing result order, and `order_by_score()` does not require projecting
scores. Without either method, result behavior is unchanged.

```python
neighbors = (
    docs.search([0.1, 0.2, 0.3], column="embedding")
    .select(["id", "content"])
    .with_score("relevance")
    .order_by_score()
    .limit(10)
    .to_arrow()
)
```

The default score column is `_score`. A custom name must not conflict with a
table column or a system field. Scores use the search engine's existing
higher-is-better convention: L2 uses `1 / (1 + squared_distance)`, cosine uses
cosine similarity, and inner product uses the dot product. Full-text results
expose BM25 scores; hybrid results expose the selected ranker's fusion scores.
Scores from different metrics or rankers are not directly comparable.

These methods also work with full-text, hybrid, and batch vector queries, and
with local or Ray vector execution. Batch output retains input-query order and
each row receives its score for that query. `where()` still filters selected
rows during lookup, so it can return fewer than the requested number of hits.

When only row IDs and scores are needed, explicitly project `_ROW_ID`:

```python
hits = (
    docs.search([0.1, 0.2, 0.3], column="embedding")
    .select(["_ROW_ID"])
    .with_score()
    .order_by_score()
    .limit(10)
    .to_arrow()
)
```

Use `select([]).with_score()` to return scores alone.

## Distributed Vector Search

On Data Evolution tables, set `execution="ray"` to run single or batch vector
queries on Ray workers and return Arrow results to the driver. To fetch the
projected rows on workers, use [`to_ray()`](#return-search-rows-as-a-ray-dataset).

Install the same versions of PyPaimon, `pypaimon-rust` and Ray on the driver
and every worker. All workers need access to the table's storage.

```shell
python -m pip install 'pypaimon[ray]'
```

```python
import ray

ray.init()  # Use address="auto" to connect to an existing cluster.

neighbors = (
    docs.search(
        [0.1, 0.2, 0.3],
        column="embedding",
        pre_filter="category = 'lake'",
    )
    .select(["id", "content"])
    .limit(10)
    .to_arrow(
        execution="ray",
        concurrency=4,
        ray_remote_args={"num_cpus": 1},
    )
)
```

For `to_arrow()`, `execution` defaults to `"local"`. `concurrency` is a positive
integer limiting the number of in-flight Ray tasks, with a default of 4.
`ray_remote_args` supplies Ray task options, including resources and retry
settings. PyPaimon manages `num_returns`. These two arguments require
`execution="ray"`.

For single and batch vector queries, `to_pandas()` and `to_list()` accept the
same `execution`, `concurrency`, and `ray_remote_args` arguments as `to_arrow()`.
For example, use `query.to_pandas(execution="ray", concurrency=4)` to return a
DataFrame, or one DataFrame per query for a batch. Result conversion runs on the
driver after the search and lookup complete.

Batch queries use the same execution options and return one Arrow table per
input vector, in input order:

```python
batch_neighbors = (
    docs.search_vectors([[0.1, 0.2, 0.3], [0.4, 0.5, 0.6]], column="embedding")
    .select(["id", "content"])
    .limit(10)
    .to_arrow(execution="ray", concurrency=4)
)
```

Each query uses a single snapshot across all tasks and retries. Use
`snapshot_id` or `tag_name` with `search()` to select a specific snapshot.
Keep the snapshot's files available until the query finishes. If a task
exhausts its retries, the query fails.

Large batches require more memory for candidates and results. Split large
collections of query vectors into smaller batches when necessary.

## Full-text and Hybrid queries on Ray

Full-text and Hybrid queries accept `execution="ray"`, `concurrency`, and
`ray_remote_args` on `to_arrow`, `to_pandas`, and `to_list`, matching vector queries:

```python
rows = (docs.search("robot grasp", column="content")
        .with_score().order_by_score().limit(20)
        .to_arrow(execution="ray", concurrency=4))
```

Use the [same Ray setup](#distributed-vector-search) for full-text and hybrid
queries on Data Evolution tables. Hybrid routes share one snapshot and a
single `concurrency` limit.

### Scheduling a search plan

To run a search plan with a custom scheduler, pass a `SearchTaskExecutor`
to `read_plan()` or `read_batch_plan()`. This example uses Ray.

```python
from pypaimon.ray.search_execution import RaySearchTaskExecutor

builder = (table.new_batch_vector_search_builder()
           .with_vector_column("embedding")
           .with_query_vectors([[0.1, 0.2, 0.3], [0.4, 0.5, 0.6]])
           .with_limit(10))
plan = builder.new_vector_search_scan().scan()
results = builder.new_batch_vector_search_read().read_batch_plan(
    plan, executor=RaySearchTaskExecutor(concurrency=4))
```

A custom scheduler implements `map(tasks, ordered=True)`. Native execution
supplies `pypaimon_rust.SearchTask` objects. Each worker calls `task.execute()`
and returns a `pypaimon_rust.SearchTaskResult`. Yield `(ordinal, result)` pairs
in input order. Both objects support pickle for remote execution. The SDK
closes the result iterator and signals cancellation across the query's routes
on failure.

Ray sends Python and Native tasks directly to workers. It schedules shared
dependencies once per batch and passes their results to
`task.execute(*dependency_results)`.

To search only a subset of the planned sources, pass the selected splits
and the original snapshot to the plan constructor. Native execution returns
Rust SDK scans, readers, plans and results directly. In this vector example,
the native plan type is `pypaimon_rust.VectorScanPlan`.

```python
selected = type(plan)(plan.splits()[:1], plan.snapshot())
results = builder.new_batch_vector_search_read().read_batch_plan(selected)
```

The reader searches only the supplied splits. An empty selection returns
no results. Plans, scans and readers can be pickled for transport to workers.
The plan retains its snapshot even if the table advances. Pass the captured
plan to `read_plan()` or `read_batch_plan()` for primary-key vector searches.
Primary-key full-text splits must share the same snapshot. Native Data Evolution
results expose scores by row ID through `row_ids()`. Primary-key results expose
physical positions through `positions()` and typed splits through `data_splits()`.

Hybrid builders expose `execute(executor=...)` for the same scheduler.
PyPaimon's existing `execute_local()` methods retain their local defaults.

## Search Hybrid

Use `search_hybrid` to combine vector and full-text routes, then rerank the
merged candidates. Create the indexes required by the routes you use.

Pass route specs to `search_hybrid`. Each route can set its own candidate
`limit`, `weight`, and vector index `options`. String text routes infer the
text column when the table has exactly one text column. To target a specific
text column, pass `column` to `pm.text_route`.

`pre_filter` is applied before ranking. It accepts a SQL-like predicate string.
On data-evolution tables, ordinary data predicates are applied to both vector
and full-text routes before each route selects its candidates. The vector
route retains the `global-index.filter.refine-from-data` behavior described
above, while the full-text route verifies data predicates through a filter-column
read. Partition-only predicates prune both routes without that extra read.

```python
# This example assumes the table is partitioned by dt.
hybrid = (
    docs.search_hybrid(
        [
            pm.vector_route("embedding", query_vector, limit=50),
            pm.text_route("paimon vector", column="content", weight=0.2),
        ],
        pre_filter="dt = '2026-07-01'",
    )
    .rerank("rrf")
    .limit(10)
    .to_list()
)
```

For multiple vector fields, add multiple vector routes:

```python
hybrid = (
    docs.search_hybrid(
        [
            pm.vector_route(
                "image_embedding",
                image_vector,
                weight=0.7,
                limit=50,
                options={"nprobe": "8"},
            ),
            pm.vector_route(
                "text_embedding",
                text_vector,
                weight=0.3,
                limit=50,
            ),
            pm.text_route("paimon vector", column="content", weight=0.2),
        ],
        ranker="weighted_score",
    )
    .limit(10)
    .to_list()
)
```

Dictionary route specs are also accepted:

```python
hybrid = docs.search_hybrid(
    [
        {
            "column": "image_embedding",
            "vector": image_vector,
            "weight": 0.7,
            "limit": 50,
            "options": {"nprobe": "8"},
        },
        {
            "column": "text_embedding",
            "vector": text_vector,
            "weight": 0.3,
            "limit": 50,
        },
    ],
)
```

Dictionary vector routes also accept `anns_field`, `data`, and `param` aliases.

## Search a list of embeddings with MultiVector

On a Data Evolution append table, a row can store multiple embeddings in an
`ARRAY<VECTOR<FLOAT, d>>` or `ARRAY<ARRAY<FLOAT>>` column. Build a range-sharded
vector index with the cosine metric. For variable-length inner arrays, set the
embedding dimension when building the index.

`with_multi_vector()` ranks each row by the sum of the best cosine match for
each query vector. The matrix produces one top-K result.

```python
table = docs.raw_table
table.create_global_index("chunks", "ivf-flat", options={"ivf-flat.dimension": "3"})
result = (
    table.new_vector_search_builder()
    .with_vector_column("chunks")
    .with_multi_vector([[1.0, 0.0, 0.0], [0.0, 1.0, 0.0]])
    .with_limit(10)
    .execute_local()
)
read = table.new_read_builder().with_projection(["id"])
plan = read.new_scan().with_global_index_result(result).plan()
rows = read.new_read().to_arrow(plan.splits())
```

## Search Vectors

Use `search_vectors` to query one vector column with multiple vectors on a
Data Evolution table. The method returns one result set per input vector,
in input order. The limit and post-filter apply separately to each result set.

```python
batch_neighbors = (
    docs.search_vectors(
        [
            [0.1, 0.2, 0.3],
            [0.4, 0.5, 0.6],
        ],
        column="embedding",
        pre_filter="category = 'lake'",
    )
    .limit(10)
    .to_list()
)
```

## Return search rows as a Ray Dataset

On Data Evolution tables, use `to_ray()` to return vector search results
as a Ray Dataset. The `execution` option selects where candidate search runs.
It defaults to `"ray"`. Use `"local"` to
search for candidates on the driver. With either option, Ray workers fetch the
projected rows when you consume the Dataset.

```python
ds = (docs.search([0.1, 0.2, 0.3], column="embedding")
      .select(["id", "content"])
      .limit(100)
      .to_ray(execution="ray", concurrency=4, override_num_blocks=4))
```

Search runs eagerly. Row lookup is lazy and uses the snapshot captured during
search. Retain that snapshot's files until downstream Dataset actions finish.
`search_vectors(...).to_ray()` returns one Dataset per input vector, in input
order. Each Dataset runs its own lazy lookup on the shared snapshot when consumed.

`where()` filters the candidates during lookup without refilling top-k. On
data-evolution tables, `with_score()` adds scores and `order_by_score()` performs
a distributed global sort, breaking ties by ascending row ID. Empty results
retain their output schema, including the score column when requested.

BLOB values are serialized descriptors, as with `scan().to_ray()`. Pass the
Dataset to `docs.map_with_blobs(...)` to resolve payloads on workers. Projections
must be nonempty and have unique names.
