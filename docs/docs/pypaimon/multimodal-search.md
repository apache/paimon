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

The index implementations used below require optional packages:

```shell
python -m pip install 'pypaimon[vindex,full-text]'
```

Use Python 3.9 or newer for this combination. Index creation requires data in the
target columns; replace the small illustrative vectors with data appropriate for
the chosen index's training requirements. In the examples, `docs` is the table,
`pm` is `pypaimon.multimodal`, and query vectors must match their column dimensions.

## Create Index

Use `create_index` to create the global indexes used by search APIs. The
`index_type` argument is required; the multimodal API does not choose a default
index implementation. Use `full-text` for full-text indexes.

```python
docs.create_index("embedding", index_type="ivf-flat")
docs.create_index("content", index_type="full-text")
```

### Creating and dropping global indexes

Use a fresh [Python API table](./python-api) from the target branch for
`create_global_index()` and `drop_global_index()`. Both operations reject
pinned views, time travel selectors and incremental scans. The same rule
applies to `dry_run=True` and the explicit builders.

| Selection | Effect on create and drop |
| --- | --- |
| Omit both selection arguments | All partitions |
| `partitions={"region": "us"}` or a list of such dictionaries | Matching partitions |
| `partitions=[]` | No files, no commit and a count of zero |
| `partition_filter=predicate` | Partitions matching a predicate on partition columns |
| An empty dictionary, a dictionary in `partition_filter`, or both arguments together | `ValueError` |

A partition spec and the equivalent predicate accept the same Arrow scalar
literals. For example, `partitions={"region": pa.scalar("us")}` selects the same
rows as `partition_filter=builder.equal("region", "us")`.

With native execution, both local operations run in Rust and return file
counts. To commit separately, import `GlobalIndexBuilder` or
`GlobalIndexDropper` from `pypaimon.globalindex` and call `build()` to
obtain commit messages.

Index commits can retry after an unrelated append. They reject missing
source rows, changed indexed columns in Data Evolution tables and stale file
deletions. Set `commit.user-prefix` to label commits as `<prefix>_<uuid>`.

To inspect the branch head, call `table.metadata_reader().index_entries()`.
For a pinned view, pass `table.resolve_snapshot()` as the first argument
and an optional entry filter as the second. Passing `None` explicitly returns
an empty list, even if a writer has since committed to the branch.

### Centroid shards and Bitmap filters

On a Parquet Data Evolution append table, use `ivf-flat.sharding=centroid`
to train a router and build a vector shard for each populated centroid.
Use `extra_fields` to map scalar column names to `bitmap`. Each independent row-ID range
must contain at least one non-null vector. Paimon writes one Bitmap per configured scalar
column, even if every value of that column is null.
Searches can use these Bitmaps for equality, `IN`, null checks, and their `AND`
and `OR` combinations before ranking.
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

Builds and searches use native execution on local filesystem and supported REST tables.
Use a `pypaimon-rust` build that supports the 30-byte centroid descriptor and MultiVector APIs.
The source is available on the [paimon-rust main branch](https://github.com/apache/paimon-rust/tree/main/bindings/python).
When a search selects both range and centroid indexes of the same type, it uses
native planning for all selected ranges. With a scalar predicate and no
applicable scalar index, the search filters the ANN candidates returned by the probes.
Probe options and rebuild behavior are described in the [Centroid Vector Index guide](../multimodal-table/global-index/centroid-vector).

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

The driver plans row ranges from one snapshot. Range builds skip existing index
coverage. Centroid builds replace the prior indexes for the selected partitions.
Workers build files and the driver commits the additions and replacements after
all shards succeed. `concurrency` bounds running shards.
`global-index.build.parallelism` controls local thread-based builds.
Install the same Python dependencies and native runtime on every worker and use
storage accessible to the entire cluster.

Write tasks require `max_retries=0` and `retry_exceptions=False` by default.
On a task failure, the driver stops submissions and waits for dispatched tasks.
Uncommitted outputs can remain for orphan-file maintenance. Retain the source
snapshot's files until the build and its commit finish.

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

Full-text data predicates are evaluated before Top-K selection. PyPaimon reads
the predicate's columns and row IDs at the search snapshot, then passes the
matching row IDs to the full-text index. Scalar indexes can prune this read,
but partial scalar-index coverage does not exclude matching rows covered by
the full-text search plan. This filter read can scan all candidate rows;
partition-only predicates keep the existing partition-pruning path. For
unindexed data in `full-text-index.search-mode=full`, filtering preserves the
unfiltered corpus used to calculate BM25 statistics.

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

For local single-vector searches on data-evolution tables with the Python read
backend, NaN scores rank after all numeric scores. A NaN row can appear in the
top K only when fewer than K candidates have numeric scores. Ties, including
ties between NaNs, favor the smaller row ID. Returned NaN scores retain their
original value.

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

Use `select([]).with_score()` for scores alone. When either score method is
enabled and the explicit projection contains only `_ROW_ID` or is empty, the
query skips final row lookup if there is no `where()` and query authorization
is disabled. Raw search, prefiltering, and vector refinement can still read
data. Historical snapshot and deletion semantics remain the same. Plain
`select([])` without either method retains its existing behavior.

## Native local search

These examples use a [Python API table](./python-api) from
`catalog.get_table()`. The `docs` object above uses the higher-level
multimodal API. Choose the execution backend when opening the catalog or
table. Native errors propagate to the caller. Use `native.enabled=false`
for Python-only features.

### Vector search

With `native.enabled=true`, Rust executes local
[vector searches](../multimodal-table/global-index/vector#vector-search)
on filesystem and REST tables. Single-vector searches support Data Evolution
and configured primary-key vector indexes. Batch searches use the Data
Evolution result API.

Rust plans one snapshot, applies scalar and partition filters before Top-K,
searches indexes, scans uncovered rows and performs refinement. The returned
Python result can be passed to `with_global_index_result` for row lookup, including
scored physical-position splits for primary-key tables. Distributed Ray searches keep the
selected backend for planning and reading.

### Full-text search

On filesystem and REST Data Evolution tables with row tracking and Parquet
files, `native.enabled=true` delegates local full-text search to Rust.
For a table with an indexed `content` field and a `category` column, use
`with_filter()` to restrict matches before ranking.

```python
import json

predicate = table.new_read_builder().new_predicate_builder().equal('category', 'news')
result = (table.new_full_text_search_builder()
          .with_query('content', json.dumps({'match': {'query': 'paimon'}}))
          .with_filter(predicate)
          .with_limit(10)
          .execute_local())
```

Primary-key full-text indexes accept only partition filters. Both local and
staged searches reject a filter on a non-partition field. All modes require
a full-text index definition, including `full` and `detail`.

Rust uses one snapshot and applies the documented
[row filter and BM25 scoring rules](../multimodal-table/global-index/full-text#row-filters).
The `fast`, `full` and `detail` modes follow Java coverage semantics.
Scalar candidate refinement obeys `global-index.filter.refine-from-data`.
Search predicates `contains`, `endsWith`, and residual `LIKE` require
refinement for both BTree and bitmap indexes, as in Java. Simple `LIKE`
patterns are first rewritten to equality, prefix, suffix or substring
predicates. Equality and prefix retain the underlying index's exactness.

### Vector index range reads

Native vector indexes (`ivf-flat`, `ivf-pq`, `ivf-sq`, `ivf-rq`, and `diskann`)
read multiple file ranges concurrently when the input stream supports
thread-safe positional reads. Set the table option `vindex.read.parallelism`
to a positive integer to control the maximum number of concurrent reads per
index reader, including reads from concurrent native query callbacks.

The default is **4** for remote index paths and **1** for local paths (including
`file://`). Setting it to **1** disables range-level concurrency. Streams that
only support `seek` and `read` remain serialized. Workers are created lazily
and released when the index reader closes. Separate readers have separate
budgets. Shard search and native compute concurrency are independent of this
setting.

### Local index builds

With `native.enabled=true`, Rust builds local full-text and vector indexes
for eligible filesystem and REST Data Evolution tables. Set
[`global-index.build.parallelism`](../multimodal-table/global-index/manage-indexes#shared-options)
on the table or per build. Each shard owns its writer. Commit messages retain
shard plan order.

`GlobalIndexBuilder.build()` returns unpublished messages for either committer.
A failed build waits for started shards and cleans its private outputs.
After messages are returned, the caller owns those files. A failed or uncertain
commit retains them. Abort only when the messages will never be committed.

### Vector index training

The native vector index writer submits training vectors in bounded batches.
`<index-type>.train.sample-ratio` (or its field-level override) selects
the same evenly spaced non-null vectors in the same order. Native training
receives the final corpus size for automatic IVF sizing. This bounds Python
training buffers. Native training and index construction have their own
memory requirements.

### Vector fallback scoring and refinement

Raw vector fallback and refinement score regular FLOAT vectors in bounded
blocks using NumPy. List, large-list and fixed-size-list Arrow arrays are
supported, including slices and multiple chunks. Null or unsupported blocks
use the scalar path. Candidate filters are applied before scoring.

L2 and cosine retain scalar accumulation order. Inner product retains Python
`sum` semantics, including its behavior on newer Python versions. Existing
Top-K tie-breaking rules are preserved. The same scoring path is used for raw and
refined primary-key vector results.

## Distributed Vector Search

Use `execution="ray"` to execute vector queries across Ray workers and return
Arrow results to the driver. Single and batch vector queries are supported on
data-evolution tables and, with the Python read backend, on primary-key tables.
Batch queries return one Arrow table per input vector, in input order.
Full-text and hybrid queries are described below.

For primary-key tables, open the catalog with `native.enabled=false`. Search
parallelism is limited by the number of matching buckets. Refinement and Arrow
result lookup run on the driver. To fetch projected rows on Ray workers, use
[`to_ray()`](#return-search-rows-as-a-ray-dataset).

Install the same PyPaimon and index dependencies on the driver and workers:

```shell
python -m pip install 'pypaimon[ray,vindex]'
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

Ray schedules tasks from the selected search backend. With Native reads enabled
on a supported REST table, Rust performs the query, filtering and ranking on the
driver and workers. Install the same Native SDK on every node. Selecting Ray
does not force Python search execution. A failure after execution starts is
propagated without rerunning the query through another backend.

For single and batch vector queries, `to_pandas()` and `to_list()` accept the
same `execution`, `concurrency`, and `ray_remote_args` arguments as `to_arrow()`.
For example, use `query.to_pandas(execution="ray", concurrency=4)` to return a
DataFrame, or one DataFrame per query for a batch. Result conversion runs on the
driver after the search and lookup complete.
Single-vector Ray queries require finite query values and fail if stored
vectors produce NaN scores.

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

For data-evolution tables, each batch task handles all query vectors for one split:
index workers reuse an open shard across bounded query blocks, and raw workers stream each data
split once with a separate top-k for each query. For refinement, the driver
selects each query's global candidates, then workers stream their union once per
read split, scoring each row only for the queries that selected it. Shared final
row lookup runs on the driver. The entire batch uses one read snapshot.
Candidate traffic and result memory grow with the number of query vectors;
split large query collections into smaller batches when necessary.

For data-evolution tables, the driver fixes one read snapshot and plans the query.
Workers search individual index shards and, when required by the table's search mode, scan unindexed data.
They return candidate row IDs and scores. For vector queries with
refinement enabled, the driver first selects the global candidate set, then
workers read and score those candidate vectors using the index's persisted
metric. The driver merges their results and retains the local rules for
filtering and final row lookup.
In particular, `pre_filter` filters candidates before ranking; `where()` filters
the selected rows and can return fewer than the requested number of results.

For indexed searches on data-evolution tables using the Python backend, workers
evaluate scalar predicates and build live-row filters at the query snapshot.
Tasks using the same scalar index files
share one Ray scalar-index evaluation; its result is passed directly to dependent
tasks without materializing the bitmap on the driver. Candidate verification
reads only filter columns and row IDs in the task's shard range, without scanning
the scalar indexes again. The final shard filter is reused across a batch's query
vectors. This lets expensive verification scale with search concurrency; partially
overlapping scalar index inputs can still cause repeated index reads.
The Native backend resolves shared snapshot filters in Rust before distributing
index and data-reading tasks. Query matrices and other shared task context are
transported once per task group.

Index search, raw scans, refinement, lookup, and task retries use the same read
snapshot. The existing `snapshot_id` and `tag_name` arguments to `search()` also
work with Ray execution. A failed task fails the query rather than returning
partial results. Snapshot pinning does not prevent file expiration; the files
needed by the query must remain available for its duration.

All workers must be able to access the table's storage. Local filesystem paths
are suitable for a local Ray cluster; multiple nodes require shared storage.
Each index task searches one shard, while its native index I/O settings still
apply. Raw-scan parallelism is limited by the number of planned read splits,
controlled by the table's `source.split.target-size` option. For data-evolution
tables, refinement also uses planned read splits; workers return scores for merging.
For Arrow results, final row lookup runs on the driver. Candidate traffic grows
with the number of index shards and the configured refinement budget, so Ray
execution is most useful when shard search or raw scanning outweighs scheduling
and transfer costs. Small queries can be faster locally.

For data-evolution tables, local and Ray index searches merge shard results
incrementally in plan order. The concurrency limit bounds running tasks plus completed results waiting for
earlier shards, so a slow shard can delay further submissions. Global top-k
selection still uses all merged candidate scores, whose storage grows with the
number of unique candidate rows per query.

## Full-text and Hybrid queries on Ray

Full-text and Hybrid queries accept `execution="ray"`, `concurrency`, and
`ray_remote_args` on `to_arrow`, `to_pandas`, and `to_list`, matching vector queries:

```python
rows = (docs.search("robot grasp", column="content")
        .with_score().order_by_score().limit(20)
        .to_arrow(execution="ray", concurrency=4))
```

This path supports data-evolution tables and requires `pypaimon[ray,full-text]`
on every worker (plus `vindex` for native vector routes). Index shards run as
bounded Ray tasks. Full-text raw fallback runs on one worker with the complete
uncovered corpus, preserving existing BM25 statistics; that corpus must fit the
worker's memory. Pre-filters and deletion vectors keep the local ranking semantics.

Hybrid routes share one resolved snapshot, use Ray for their shard work, and
reuse the existing RRF, MRR, or weighted-score fusion on the driver. Concurrent
routes share the query's task budget, so `concurrency` bounds the whole query.
Final Arrow/Pandas row lookup
remains on the driver. Native resources close on workers; task errors propagate
and pending read tasks are cancelled.

### Scheduling a search plan

Lower-level vector, batch-vector and full-text readers accept an optional
`SearchTaskExecutor` in `read_plan()` or `read_batch_plan()`. The reader keeps
ownership of the complete snapshot-scoped query, including global candidate
selection and refinement. A scheduler only places the backend's serializable
tasks and returns their results:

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

Plans contain ordinary snapshot and typed split metadata. A copied, pickled,
or Python-constructed plan can be passed to a Native reader without choosing
the Python backend. The Native SDK also accepts snapshot and split objects
through its plan constructors. For example, to execute an explicitly selected
set of sources:

```python
from pypaimon.table.source.search_types import VectorSearchScanPlan

selected = VectorSearchScanPlan(plan.splits()[:1], plan.snapshot())
results = builder.new_batch_vector_search_read().read_batch_plan(selected)
```

The supplied splits are authoritative: readers do not add uncovered raw ranges
or rediscover other search indexes. A Native plan without a captured snapshot
must have no sources and never selects the latest snapshot. Query vectors, limits and
filters belong to the reader. Rust Core coordinates global candidate selection
and refinement; its internal shard protocol is separate from the public source
plan.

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

Use `search_vectors` for multiple query vectors against one vector column. It
returns one result set for each input vector, preserving input order.
For Arrow results on data-evolution tables, batch queries can share a lookup
of their combined row IDs. On primary-key tables using the Python read backend,
eligible queries that hit the same data file can share reads of the selected
physical row positions. When each file is selected by at most one query, each
query uses its own lookup and can read its files in parallel. The limit and
post-filter apply to each query's result set.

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

Vector queries on data-evolution tables and primary-key tables using the Python
read backend can return a Ray Dataset with `to_ray()`. The `execution` option
selects where candidate search runs. It defaults to `"ray"`. Use `"local"` to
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
