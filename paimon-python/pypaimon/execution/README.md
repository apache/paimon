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

# Python and Native execution backends

`execution` contains the Python and Native implementations of Paimon operations
and the execution logic they share.

Keep this boundary when adding or moving code:

* `execution/common` contains implementations used by both backends. These
  modules depend only on shared contracts and must load neither backend.
* `execution/python` implements Paimon scanning, file reading, merging, writing,
  updates, commits and indexes in Python.
* `execution/native` adapts the corresponding operations to `pypaimon_rust`.
  General Native execution algorithms belong in Rust Core.
* Public read contracts live in `table/source`. The table selects the backend
  when it creates a builder. Only builder options and validation are shared
  in `execution/common`. Native builders return the SDK's `TableScan` and
  `TableRead` directly. Python scans and readers live in `execution/python/read`.
* Ray and Torch worker scheduling, dataset/sink adapters, prefetch and shuffle
  stay with their framework integrations. They call the public table APIs and
  do not need duplicate Paimon backend implementations.
* Match Paimon capabilities, not filenames: Python reader/index helper modules
  can support a corresponding Rust operation without a same-named Rust file.
  Format/Object file readers have Rust Core counterparts and remain backends.

```text
pypaimon/
  branch/                       BranchManager contract, validation and paths
  catalog/                      Public factory, shared catalog contracts and models
  common/
    auth_transform.py           REST transform names used in authorization rules
    binary_io.py                Java data streams and Paimon BinaryArray encodings
    data_file_meta_serializer.py DataFileMeta and SimpleStats for splits and commits
    split_serializer.py         Cross-language SplitSerializer frames
    file_io.py                  Storage contract and filesystem factory entry point
    metadata.py                 Field comparisons for index metadata and subclasses
    options/                    Shared option definitions and typed conversion
    predicate.py                Predicate tree and literal validation
    predicate_utils.py          Literal normalization and predicate binding
    projection_parser.py        Column paths, aliases and projection expressions
    read_projection.py          Reader fields, projected names and Arrow result schemas
    read_support.py             Reader options and copies, managed Arrow streams, cleanup and BLOB parallelism
    uri_reader.py               HTTP and file readers for BLOB references
  diagnostics/                  EXPLAIN results, rendering and scan counters
  schema/
    data_types.py               Logical types, field IDs and standalone Arrow conversion
    arrow_schema.py             Read nullability and shared Arrow input compatibility
    variant_read_type.py        Typed Variant projection metadata
  table/source/                 Public read contracts, plans and splits
  write/                        Public commit callback and context
  table/data_evolution_merge_into.py  MERGE clauses and column references
  globalindex/                  Public index contracts and backend coordination
  index/                        Shared index metadata
  management/                   Permission and policy models, requests and catalog interfaces
  manifest/schema/              DataFileMeta and SimpleStats for split and commit serialization
  snapshot/                     Snapshot value, commit identifiers and scan selectors
  table/source/                 Scan plans, split models and source contracts
    plan.py                     Plan types and access to captured splits
    split.py                    Physical files and split metadata
    indexed_split.py            Row ranges and scores
    sliced_split.py             Per-file slices
    query_auth_split.py         Split and captured authorization result
  utils/sharding.py             Row bounds shared by scans and datasets
  table/system/                 System table definitions, SystemSplit and read builders
  torch/
    factory.py                  TableRead.to_torch options and dataset selection
    dataset.py                  Map-style and streaming PyTorch datasets
    factory.py                  Dataset construction and option validation
  ray/
    datasource.py               Ray read tasks
    split_provider.py           Catalog and preplanned split providers
    write.py                    Write planning, group tasks and partition statistics
    write_schema.py             Conversion from Ray blocks to the target Arrow schema
    datasink.py                 Worker writes, coordinator commits and snapshot reporting
    global_index_build.py       Native Ray index tasks, shard workers and failure draining
  execution/
    common/
      read.py                   Batch and stream filter, projection and reader options
      write.py                  Shared builder options and distributed write methods
      catalog.py                Load data and system tables on the selected branch
      commit.py                 Batch and stream lifecycle and callbacks
      commit_message.py         Mutable file increments for Python writers and native imports
      commit_options.py         Commit settings and retry limits shared with Ray
      commit_rows.py            Java v14 commit message encoding and binary metadata rows
      merge_arrow.py            Arrow schemas, sources and qualified MERGE callback columns
      merge_inputs.py           MERGE backend checks and self-merge detection
      pandas_input.py           DataFrame conversion using the writer's column layout
      row_id.py                 Row ID plans, shard ranges and conflict checks
    python/
      catalog_branch_manager.py Catalog-managed branches for Python tables
      file_io.py                PythonFileIO range reads, BLOB scheduling and format writers
      filesystem_branch_manager.py Filesystem branches for Python tables
      catalog/                  Filesystem, JDBC and REST catalogs and loaders
      common/                   Range reads, blob index cache and transform schema
        external_path_provider.py Placement of new data and index files
        options.py              Python catalog, storage and per-field options
        table_options.py        Python scan, writer, cache and index settings
      schema/                   Type casts, field defaults, column directives and physical schemas
        avro.py                 Arrow schema conversion for fastavro
        nested_types.py         Nested type checks for Python readers, writers and schema validation
      snapshot_manager.py       Snapshot paths and filesystem lookup
      snapshot/                 Snapshot loaders, time travel and publication
      table/                    Format, Object and Iceberg tables and rollback
        simple_table.py         Fixed-schema base for Python file tables
      utils/                    Typed paths, numeric and calendar conversions, batches and 32-bit bitmaps
      partition_spec.py         Typed partition values for reads and commits
      casting/                  Old-file array value casts
      map_blob_key_serializer.py Physical MAP BLOB key encoding for readers/writers
      variant_shredding.py      VARIANT value encoders shared by Python readers
      manifest/                 Manifest entries, Avro codecs, manifest I/O, sidecars and partition listing
      read/                     File scanners, readers, predicate evaluation and merge execution
        table_scan.py           Python scan selectors, planning and statistics
        table_read.py           Python row readers and result conversions
        explain.py              Split summaries and pruning counts from Python scans
        projection.py           Flat file-reader fields and nested Arrow extraction
        raw_files.py            Physical file coverage for external readers
        torch_prefetch.py       Concurrent Python row producers for PyTorch
        window_index.py         Contiguous window planning and frame selection
        push_down.py            Predicate pruning and Arrow filter eligibility
        predicate.py            Row evaluation, statistics pruning and Arrow expressions
        arrow_predicate.py      Arrow predicate and transform helpers
        auth_support.py         Resolve access rules and attach them to planned splits
        query_auth_rules.py     Validate schemas and resolve columns required by access rules
        search/                 Vector/text/hybrid search, hit selection and batch lookup
          primary_key_splits.py File positions and ranges for Python primary-key search
        system/                 System table materialization, filtering and projection
        temporal.py             As-of, interpolation and window matching
        blob_view_lookup.py     Upstream Blob descriptor planning, loading and resolution
        interval_partition.py   Primary-key sorted-run grouping
        map_shared_shredding.py Physical MAP decoding and selected-column pruning
        variant_shredding.py    Physical VARIANT reconstruction and shredding
      deletionvectors/          DV bitmap codecs, file I/O and deleted-row filtering
      write/                    MERGE conditions, row-kind filtering, file writers, commits and updates
        row_utils.py            Named row values and BLOB conversion for Python writers
        commit_message_serializer.py Java v14 commit message decoding
        merge_transform.py      Projection planning and first-match clause evaluation
        merge_assignment.py     Arrow assignment and callable evaluation
        search/batch_vector_search.py Python batch query representation
      globalindex/              Index file codecs, option translation, readers and writers
        vindex/vindex_input.py  Python callback streams and reader ownership
      index/                    Primary-key index definitions, source selection and sorted-index grouping
      merge_engine_dispatch.py  Python merge-function selection
    native/
      catalog/                  Rust catalog handles, loaders and REST adapter
      runtime.py                Lazy SDK discovery and process safety
      schema.py                 Rust field conversion and Arrow schemas for reads and writes
      table.py                  Rust table/configuration bridge
      read/                     Rust scan/read/search, temporal and system metadata adapters
      write/                    Rust write/commit/update/index adapters
```

## Public APIs and dependencies

Use `CatalogFactory` and table builders to select a backend. Tests of concrete
implementations import them from `pypaimon.execution.python` or
`pypaimon.execution.native`. Shared models can be used without loading either backend.

Corresponding Paimon APIs keep configuration, validation and explicit delegation;
they do not inherit either backend. Documented public method signatures, defaults, class
paths and supported subclass/instance hooks remain stable. Shared input/result
contracts include schemas, predicates, plans, splits and commit messages.

The public factory selects the backend before loading a built-in catalog.
`CatalogFactory.CATALOG_REGISTRY` is a dictionary of custom registrations.
An entry overrides the built-in catalog with the same name. Removing the entry
restores the default selection based on `native.enabled`. Native passes the
metastore to Rust, including JDBC connections for SQLite, MySQL and PostgreSQL.
Set `native.enabled=false` to use Python DB-API drivers for JDBC catalogs.
Only its REST client needs `config_required` to reuse resolved options for
BLOB dependency reads.

Both backends share system table routing. Each backend owns branch operations,
schema validation, table construction, partition operations and conversion
between catalog models and its transport types.

Neither backend imports the other. Native adapters do not construct or retain
Python executors. Python implementations do not load the optional Native SDK
just because it is installed. The factory selects the table implementation once
using `native.enabled`. The table and its copies retain that choice across
planning, reading, writing and committing. When a native factory declines an
operation, the adapter raises `NotImplementedError` with the option for selecting
Python. Setup and execution failures propagate to the caller. A captured
row-ID plan and its table must use the same backend, as must the source and
target of a table MERGE. Shared plans and commit messages keep their public representations.

Tables return backend-specific batch and stream builders. Native scans and
readers pass predicates and fields directly to the Rust SDK. A batch scan
reuses its SDK scan until the selection changes. The Rust table owns captured
snapshots, including an explicitly empty view, across reads, searches and
worker serialization. Streaming builders return the backend cursor directly.
It owns pending acknowledgements, restore and cancellation. Only Python
execution constructs a file scanner. Writer metadata
restoration uses the selected executor's private scanner and retains its
write authorization boundary.

Batch and stream updates return the selected row-ID and shard updaters directly.
Ray MERGE routes deletes using the captured plan on the selected backend.
The postpone builder belongs to that backend. Ray supplies the worker plan
when constructing it, and Rust applies the plan to one writer.
Native builders return a single adapter around the Rust writer.
Python builders return concrete batch, stream or postpone writers directly.
Python MERGE and keyed upserts construct their nested Python writers in the executor.
An operation that selected Python keeps its nested update/delete writers and
writer-owned metadata restoration in Python, including MERGE actions and
dynamic-bucket HASH validation. A committer that selected Python retains it
for subsequent rounds even if later messages could use Native. Private schema,
routing and rewrite algorithms
call their executor's helpers; public method overrides and user callbacks remain
public hooks. Broadcast file indexes retain their captured snapshot and are
consumed by the explicitly selected Python workers without per-worker rescans.
Python Blob View and search readers keep their internal source reads and scans
in Python, including captured snapshot views. Public table copies only share
resource containers; backend caches are allocated by the backend that uses them.
Hybrid queries use the table's backend for route planning, child execution and
rank fusion. Custom Python hooks require a Python table.
Each scan, reader, writer and committer selects its implementation once from
the table's execution mode when the builder creates it.
LeRobot uses the same scan interface for indexed reads. Vector index readers
belong to the selected search implementation.

A row-tracked scan can pass Arrow row IDs directly to the Rust read builder.
The scan returns a set of visible rows. Ordered batch sampling applies the
requested order and repetitions after the scan. A window dataset reuses the
input checked when it built the window index. Torch calls `supports_lookup()`
on the same row ID index used for range selection. It reads rows up front for scored
splits, untracked files and any query authorization. Ordinary filters and
deletions can require a separate read of the visible IDs.

Batch and streaming builders share projection, filtering and reader creation.
Native passes SDK plans and lists of SDK splits directly to Rust. Explicit
Python splits use the split serializer. A default stream uses the SDK schema
while an explicit projection carries the selected fields and their IDs.
An explicit snapshot ID selects the historical fields using the snapshot already
loaded by the snapshot manager. Pinning the head preserves the current read schema.
Use the `$files` system table for live data files and `$manifests` for data manifests.
Native system tables read through Rust. Python execution merges snapshot entries
in `ManifestFileManager` and owns its Avro codecs and commit conflict merging.
Both raw manifest commands use the selected execution backend and its FileIO.
Native calls Rust's `Table.list_manifests` and `Table.inspect_manifest` directly.
Python execution uses its own Avro readers. `table list-manifests` reads the
requested lists in snapshot order, retaining base, delta and changelog labels
and list names alongside the `$manifests` columns. `table manifest` reads a named
file directly and decodes statistics with each file's schema, preserving ADD
and DELETE entries in file order.

Native scans compact Arrow row IDs into ranges when the selection is set.
Python scans retain the Arrow chunks until execution.

Native builders return an SDK reader directly. Ray workers
and Torch row-ID readers reconstruct the selected backend's reader from its
options, including update mode. They do not copy runtime handles. `PythonReader`
prepares the file layout and caches once. Each Arrow stream captures its limit
and row kind when opened. Workers in one read share the authorization schema
for that read. Only the Python scanner collects partition and bucket identities.
Each backend accepts plans and explicit splits. Rust consumes SDK plans directly.
Python decodes SDK splits inside selectors and resolves nested selections
before applying authorization. Each stream retains its original row kind.

Both scans capture the builder's filters, projection and limit. Native scans
also retain update mode. Row ID ranges include both endpoints. An empty list
selects no rows. Positional slices use half-open bounds. A shallow copy
preserves the selection and opens its own scan.

PyPaimon requests balanced append shards explicitly. Primary-key tables
distribute buckets and shuffled scans distribute whole chunks. Native scans
retain the projection during shuffle so unused column files can be pruned.
Ray chooses the range count and uses the SDK plan to group native splits.
Native explain reads the summary and counters from the same plan.

Python captures a single `ScanRequest` for authorization and file planning.
A restricted query can read authorized splits but cannot list raw file metadata or run
`plan(all_files=True)`. Scan partition listings follow batch visibility. Catalog
listings and `plan(all_files=True)` include level-zero files even when a
normal batch read skips them. Statistics belong to one plan.

Postpone bucket metadata is writer state. Native obtains it from the Core write
builder, preserving per-file layout validation and write authorization without
adding SELECT requirements. Each backend computes its own input
statistics and bucket counts. Ray transports Arrow batches between workers.

Manifest-source and follow-up-scanner callbacks belong to Python execution
internals. The Python planner selects the snapshot, delta or changelog strategy.
Inspecting an unknown writer or committer attribute never initializes another
backend. The selected executor owns schemas, routing and file state.

Deletion-vector codecs, file loading and row filtering belong to Python
execution, corresponding to Rust Core's deletion-vector implementation.
`DeletionFile` and `DeletionVectorMeta` remain shared metadata in `table/source`
and `index`; importing or transporting them does not load either backend.

Python builds primary-key index definitions and selects index sources in
`execution/python/index`. Native search builders ask Rust whether a query
uses primary-key file positions or global row IDs, even when the plan is empty.
The public adapters wrap the resulting plans and scores in `table/source`.
Each raw vector split carries its scalar-only ranges through edits, reordering
and serialization. Rust recomputes the plan's filter from these ranges. Rows
requested for scoring by any raw split still participate in the search.

Native vector search keeps shard-local hits and scoring in Rust. The Python
reader applies shard offsets through `OffsetGlobalIndexReader` for single and
batch queries, including for a shard starting at zero. Native emptiness checks, offsets and top-k
selection stay in Rust and preserve the read snapshot. Once a caller obtains the
mutable bitmap, future operations use its current contents. Python execution
owns vector type checks, the paimon-vindex writer options and the full-text
SDK metadata codec. Built-in scored results support pickle after selection,
offsets and bitmap access. Custom score getters must themselves support pickle.
The public query types share one conversion from global to shard-local row IDs.

Shared logical types and read nullability rules stay in `schema`. Native
builders, readers and writers use Rust to map logical fields to Arrow.
Ray and Daft use the table's backend when preparing Arrow schemas for workers.
Declared schemas preserve column comments and write constraints. Read
results allow nulls from missing columns and schema evolution casts.
Python execution owns schema file I/O, Avro conversion and local type
change validation. It also handles numeric formatting, calendar arithmetic,
array value conversion and batch construction for its readers. Shared
metadata text and local time conversions stay in `utils`. Python commits
parse partition specs locally. Native commits pass the spec to Rust.

Public MAP projections and VARIANT values remain in `data`. The Python
executor owns Parquet shredding schemas, physical field IDs, offset handling
and column comment conversion. Native execution uses the Rust schema and
file reader. Table MERGE action selection belongs to the selected backend.
Python execution evaluates standalone Arrow assignments and SQL conditions.
Native MERGE passes a table source's read builder directly to Rust, which resolves
its schema and metadata columns on the selected snapshot. Rust normalizes
the join keys, resolves clauses and validates source columns through `MergePlan`.
The updater prepares and executes the typed actions in Rust. Local and
distributed callbacks see the same coalesced key aliases.
The Python backend handles those steps in `execution/python/write/merge_inputs.py`.
Both backends use `execution/common/merge_inputs.py` to identify self-merges and
`execution/common/merge_arrow.py` for in-memory sources, schemas and callback views.

Ray routes Data Evolution updates by the first row ID of each captured file
group. The worker passes the complete group and its snapshot to the updater.
Deletion vectors are shared within a partition and bucket, so deletes keep
their bucket-level routing. Row IDs must be integers before any payload casts.

Python dynamic bucket assignment, HASH index restoration and publication live
in `execution/python/write`. The native input assigner uses Rust. Ray and Daft
use the table's write backend to create routers and assigners. Ray also uses
that backend to resolve postpone bucket counts before workers write. The native
builder creates the Rust planner. Ray streams worker statistics as Arrow batches
to that planner and forwards the returned batch to the router and writers.
Python execution owns its own planner and bucket count mapping.

Use the `$table_indexes` system table to inspect indexes on either backend.
Python execution reads raw entries with
`IndexManifestFile(table).read_snapshot(snapshot)`.
Callers pass the selected snapshot explicitly, including `None` for an empty view.

Local native global index changes use the Rust builder's `execute()` method.
Both local execution and staged builds use the same request validation and
partition literal normalization. Explicit builders and Ray planning produce
staged messages. Python binds partition predicate positions to its partition
row layout. Rust binds by name. Publication checks row ID coverage on tracked
append tables and indexed column changes on Data Evolution tables.
The Python builder captures the scan snapshot and schema once and passes
them to local and Ray workers for every index shard. Primary-key tables use
their own file indexes.
The public sorted index metadata type delegates binary encoding to
`execution/python/globalindex`. Centroid marker checks are pure metadata
operations. The Python manifest layer validates complete centroid groups.

Permissions and policies share request validation and pagination. REST codecs
live in `execution/python/rest/management.py`. Native catalogs convert the models
directly to Rust records without loading the REST implementation.

Shared option definitions use `ConfigOption` directly. Keep definitions needed
by the shared table model or Native adapter in `common/options`. Python readers
and writers use `CoreOptions.get` with the keys in `execution/python/common/table_options.py`.
That module also handles Python-specific validation and defaults. Catalog and
filesystem settings live in `execution/python/common/options.py` alongside the
aggregate and MAP field helpers. Python formats tag retention for display.
Both backends parse durations in nanoseconds.
Only callers that ask for milliseconds round the result.

Shared table paths cover metadata directories and recorded locations.
Each backend resolves typed partition values and canonical bucket paths.
Native commits pass the serialized partition directly to Rust, including
when transporting a prepared message from a worker.
Python writers select external data and index paths in
`execution/python/common/external_path_provider.py`. Each Python index build
or bucket index writer owns its directory rotation. Native writes use Rust
for file placement.

MAP BLOB key serializers implement the physical file format and are
shared within the Python backend.

`FileIO` defines the storage operations shared by both backends. `PythonFileIO`
provides the Python implementations and format writers. `RustFileIO` delegates
to the SDK. A `UriReaderFactory` created from a FileIO reuses that instance for
all non-HTTP URIs and leaves it open when the factory closes. A factory created
from options owns the FileIOs it opens and closes them together.

The shared `Predicate` describes a filter. Python readers evaluate rows, check
file statistics and build Arrow expressions in `execution/python/read/predicate`.
Native readers pass the filter to Rust.

The catalog returns a `TableQueryAuthResult` containing the original row filters
and column masks. `QueryAuthSplit` carries that result across serialization.
Python scans and readers use `QueryAuthRules` to validate schemas and projections.
Python readers compile row filters in `execution/python/read/arrow_predicate`.
Lance export shares the JSON mask parser to identify BLOB sources.
Native execution evaluates the rules in Rust.

The Ray datasink keeps its public class and serialization hooks. Ray tasks
write blocks and report logical row counts. The coordinator filters empty
increments once and records the snapshot from the commit callback. Rust
filters batches of intact native messages. Edited messages and custom hooks
use their current Python values. Format tables validate every message.
Local and Ray MERGE use the target table's executor. A mixed UPDATE and
DELETE joins the target and source once. Ray routes the joined rows by target
file group so each worker can validate the selected actions before staging
updates. Only deletion IDs continue to bucket routing. Self-merges read the
captured group once and return references to the deletion batches.

Native primary-key batch searches pass all selections to Rust. Compatible
lookups share reads of overlapping files and retain per-query row limits.
Native multimodal scans read ordinary BLOB payloads directly from Arrow,
including ARRAY and MAP values. Video frames remain descriptors. Both batch
and streaming reads fetch those frames together through `FileIO.read_blobs()`.
Python execution fetches descriptor columns in one batch and restores row
boundaries and MAP keys.

Both backends plan a single lightweight `SystemSplit`. Its row count of one
represents a task. The reader materializes the metadata and applies filters
before projection and limit. Native readers pass these operations to Rust.

Search readers accept an optional `SearchTaskExecutor` when executing a complete
plan. `SearchTask` and its dependency/context transport contract stay in
`table/source/search_execution`; Ray only implements bounded scheduling,
context sharing and cancellation. It does not inherit a Python search reader
or select Python on behalf of a Native reader. Python's distributed adapters
own their index/filter/raw/refinement operations. Native adapters transport
opaque shared context and task bytes; Core owns both their interpretation and
global query coordination. The global candidate limit is applied before
refinement, and full-text raw fallback retains one corpus for BM25 statistics.

Vector and full-text plans are snapshot-and-split data in both backends. The
Rust SDK constructors accept typed `Snapshot` and search split objects; indexed,
raw and primary-key splits keep their own fields and index metadata. The Native
adapter translates ordinary Python plans into these values, including plans
made by Python scans or sent to another process. Existing snapshot and index
metadata codecs are private adapters, rather than a public JSON plan protocol.
Native search results carry the Rust selection through pickle. Workers reuse
the snapshot, scores and physical positions with their own table scan. Accessing
mutable splits or row IDs transfers the selection to the caller, whose edits
must be reflected by the next scan.
For unscored selections the Native adapter passes a serialized 64-bit Roaring
bitmap to Rust. Rust reads contiguous runs directly. `Table.select_split`
intersects inclusive row ranges and half-open file slices with the captured
files and any existing selection. The table determines whether the ranges
use physical positions or tracked row IDs. The result is a new `Split` that
can be read, counted, serialized or passed to `Plan` and `RowIdReadIndex`
directly. The original split stays unchanged. File order, scores for retained
rows, deletion vectors and authorization are preserved. Multi-file primary-key
merges reject nonempty split-wide ranges because each run uses file-local positions.
Readers own the table, schema, query and filter. Native selection is retained
after transport, and source subsets never add missing indexes or raw ranges.
For Native, a plan without a captured snapshot must have no sources and never
selects latest. Shard callbacks use an internal binding bridge; they are not part of Rust's public
Plan/Read API. SDK vector, batch-vector, full-text and hybrid builders share
one `execute()` entry point. PyPaimon's existing public search methods delegate
to it through the Native adapters.

## Migrating index implementations

* Use `table.create_global_index(...)` and `table.drop_global_index(...)` for
  committed changes. Use `GlobalIndexBuilder.build()` or
  `GlobalIndexDropper.build()` to stage messages for a later commit. Both
  paths apply the same branch-head and partition checks. Pass `partitions`
  or `partition_filter` to the public entry point instead of overriding
  private request methods.
* Native search splits expose the SDK's `IndexFileMeta` directly. Read the
  name with `file.file_name()`. Python manifests use `file.file_name`.
  Keep importing `IndexFileMeta` from `pypaimon.index.index_file_meta` and
  `DeletionVectorMeta` from `pypaimon.index.deletion_vector_meta`. Both
  records retain their original pickle paths in both directions between
  drivers and workers.
* Custom readers can implement `visit_vector_search` and inherit
  `GlobalIndexReader.visit_batch_vector_search`. The default collects
  futures in query order without importing either execution backend.
* Import shared identifiers such as `VINDEX_IDENTIFIERS` and
  `FULL_TEXT_IDENTIFIER` from `pypaimon.globalindex.index_types`. The
  `pypaimon.globalindex.vindex_options` and `pypaimon.globalindex.full_text_options`
  modules have been removed. The option keys passed to builders are unchanged.
  Python reader implementations use `NPROBE_PARAMETER`, `L_SEARCH_PARAMETER`
  and `READ_PARALLELISM_PARAMETER` in `execution/python/globalindex/vindex_options.py`.
  The full-text prefix belongs to the Python codec in the same directory.
* The private batch reader and range-file selection helper now live in
  `execution/python/globalindex/batch_vector_reader.py` and
  `execution/python/globalindex/vindex/vindex_input.py`. Use the public
  `GlobalIndexReader` contract for custom readers.
* Use the `$table_indexes` system table for index metadata. Python execution
  reads raw entries with `IndexManifestFile(table).read_snapshot(snapshot)`.
  A snapshot with no index manifest
  has no index entries. A referenced manifest must be readable because it
  can contain deletion vectors. Restore a missing file before retrying.
  Python counts repeated identical ADD records in older manifests once.
  Conflicting records for one file and duplicate explicit deletes still fail.
* For Python primary-key vector search, capture the plan with
  `plan = builder.new_vector_search_scan().scan()` and pass it to
  `builder.new_vector_search_read().read_plan(plan)`. Calling `read(plan.splits())`
  with nonempty splits now raises `ValueError` because it loses the snapshot.
  Full-text and vector readers apply the same file selections, row ranges
  and deletion vectors before choosing the top hits.
* Python primary-key full-text search supports FAST mode only. Use
  `read_plan(plan)` for the captured scan. The private raw full-text
  fallback and the reader's unused definition argument have been removed.
* Reload the table after a sorted key type change. Python validates key IDs
  and types at planning and again on each commit attempt. Discard stale
  staged builds and repeat `create_global_index` with the current schema.
  Commit all staged messages together, including deletes for replaced files.
  Renames and unrelated schema changes preserve compatible indexes.
* Python skips sorted runs with incompatible key types, snapshot-only
  source metadata, or an unknown build schema ID. Files without source
  metadata are also skipped after schema evolution. A Python rebuild
  replaces these runs without a separate drop. Use full search mode until
  all affected partitions have been rebuilt.
* Update checks use the IDs from each file's write schema. A coordinator
  that predates a new column can report its ID instead of its name.
  The internal update checker returns manifest deletes directly.
* Partition pruning preserves the vector column's metric from the captured
  snapshot for raw search, including batch and distributed execution.
  Import `LUMINA_IDENTIFIERS` from `pypaimon.globalindex.index_types`.
* Use the table search builder for vector queries. The standalone
  `pypaimon.globalindex.vindex_reader` facade has been removed. Python
  callback streams live in `pypaimon.execution.python.globalindex.vindex.vindex_input`
  and vector type checks in `pypaimon.execution.python.globalindex.vindex_options`.
* Replace direct imports of `pypaimon.globalindex.index_request.IndexRequest`
  with `GlobalIndexBuilder` or `GlobalIndexDropper` from `pypaimon.globalindex`.
  Their shared request base is private.
* Rebuild uncommitted Python vector or full-text shards produced by older
  workers before publishing them. Those messages lack the scan metadata
  needed to detect concurrent column updates.
* Python local and Ray builds plan shards on the driver. Custom scan
  implementations must supply the scan snapshot ID for nonempty plans.
  Keep that snapshot available until commit. Upgrade drivers and workers
  together so they use the same build context.
* Upgrade Python readers before writing new Bitmap indexes. Readers accept
  both legacy byte order and the logical key order used by Native. A legacy
  Python Bitmap index with no build schema can still require a full scan
  in Native. Rebuild it to enable ordered probes. If you tested an
  earlier build that recorded a schema ID on a byte-ordered dictionary,
  rebuild that index before using it with Native.
* Rebuild Python Bitmap and BTree indexes on timestamps with precision
  greater than six. Old Python builds lost sub-microsecond digits.
  Native can still use an old BTree, so disable global indexes for
  affected reads until the rebuild completes.
* `IndexFileMeta` equality includes deletion vector ranges, the external
  path and global index metadata. To group files by type and name alone,
  use `(file.index_type, file.file_name)`.
* Python build, drop and manifest code uses `index_field_ids(meta)` from
  `pypaimon.execution.python.globalindex.index_file_utils` to match definitions.
  A multi-column `es-index` uses all its columns in key order. A centroid
  vector index uses the vector field alone. Update conflict checks still
  include auxiliary scalar fields.
* For `fm`, `multivalue` and `rtree`, pass a single index column to create
  or drop. Both backends validate the key before applying the partition
  selection, including an empty selection.
* `IndexFileMeta`, `DeletionVectorMeta`, `GlobalIndexMeta` and `GlobalIndexIOMeta`
  compare their declared fields across subclasses. A client can annotate a
  staged delete without changing its identity. The manifest checks persisted
  fields independently of a custom `IndexFileMeta.__eq__`. A changed
  external path, deletion vector range or index source invalidates the delete.
* Internal readers that prepend a row-kind column should import
  `_add_row_kind_to_schema` from `pypaimon.common.read_projection`.
  `pypaimon.common.read_support` now handles cleanup without loading Arrow.
  When closing multiple resources, `close_read_sources` attempts every
  close and preserves the original read error or the first cleanup failure.

## Migrating management code

For both catalog backends, construct listing requests with
`pypaimon.management.list_permissions_request.ListPermissionsRequest` or
`pypaimon.management.list_policies_request.ListPoliciesRequest`. If you used
SDK request objects with a PyPaimon catalog, switch to these Python requests.
Native converts each validated request to the SDK type when listing.
Use `request.with_page_token(page.next_page_token)` for the next page.
This preserves the filters and the validated integer page size (1–1000).

Pass the target and access filter to `ListPermissionsRequest`. Both backends
use those validated values on every page. `resource()` remains available for
inspection. If a subclass previously redirected it, construct a new request
for the desired target.

Permission and policy JSON use the REST protocol field names. Remove
`FIELD_*` overrides and translate any application-specific keys before
calling `from_dict()` or after calling `to_dict()`. For example, use `type`
inside a resource JSON object and `resourceType` in a permission list query.
The catalog still returns `PagedList` with `PermissionAssignment` or
`DataPolicy` records and the server's next page token.

The nested values below no longer have standalone `to_dict()` or `from_dict()`
methods. Use the enclosing record for REST JSON. Each example assumes the
corresponding field is present and `payload` contains the full record.

| Value | Write the nested field | Read it from a response |
| --- | --- | --- |
| `PermissionColumns` | `assignment.to_dict()["columns"]` | `PermissionAssignment.from_dict(payload).get_columns()` |
| `RowFilter` | `policy.to_dict()["rowFilter"]` | `DataPolicy.from_dict(payload).get_row_filter()` |
| `ColumnMask` | `policy.to_dict()["columnMask"]` | `DataPolicy.from_dict(payload).get_column_mask()` |

For a standalone value, use its constructor and getters. For example,
`RowFilter(data["predicate"])` reads a filter and `get_predicate()` returns
the predicate string. To submit a new grant, construct a `PermissionAssignment`
with a UTC expiration time of at most millisecond precision, if supplied.
Listed grants retain the server's original expiration string, including any
finer precision.

## Corresponding execution APIs

Compare the operation's inputs, results and lifecycle when changing a backend.
Native adapters convert between PyPaimon values and Rust SDK types.

| Operation | Python execution | Native execution / Rust Core |
| --- | --- | --- |
| Batch builder | `PythonReadBuilder` | `NativeReadBuilder` |
| Batch scan | `PythonTableScan` | `TableScan` |
| Split read | `PythonReader` / `PythonTableRead` | `TableRead` |
| Stream builder | `PythonStreamReadBuilder` | `NativeStreamReadBuilder` |
| Stream scan | `AsyncStreamingTableScan` | `StreamTableScan` |
| Write | `PythonTableWrite` | `NativeTableWrite` |
| Commit | `FileStoreCommit` | `BatchTableCommit` / `StreamTableCommit` |
| Row ID / predicate update and delete | Python update executors | `BatchTableUpdate` / `StreamTableUpdate` |
| Incremental row ID update | `PythonTableUpdateByRowId` | `TableUpdateByRowId` |
| Shard update | `ShardTableUpdator` | `ShardTableUpdator` / `ShardTableUpdater` |
| Bucket routing | Python input routers | `BucketRouter` / `DynamicBucketAssignerRouter` |
| Dynamic bucket assignment | `PythonDynamicBucketAssigner` | `DynamicBucketAssigner` |
| Index build, drop and search | Python index/search executors | Native index/search adapters / Core index builders and readers |

Native scans and readers are Rust SDK objects. Each scan binds
its current filters, projection and distribution settings. Metadata scans
use the filters before projection and limit. Reads can override BLOB worker
counts and request row kinds independently on each Arrow stream. The SDK
stream scan owns polling and acknowledges consumed frames on resume.
Worker serialization retains the table and request and rebuilds SDK handles
locally. Row iterators expose standard `BlobRef` values. The Rust file system
opens their descriptor ranges directly.

Native write builders share one SDK builder per configuration. The public
writer and committer hold the SDK objects directly. Native publication converts
messages once, registers callbacks on the chosen committer and passes the
checkpoint identifier only for streams. Batch truncation uses the identifier
owned by the committer. Native listeners share the SDK context, which can be
retained after the committer closes. Reading `commit_entries` resolves the batch
of file paths using the committer's partition and bucket rules.
Native messages retain their Rust representation through publication and
serialization. For edited metadata the adapter supplies individual file and
index rows to Rust, avoiding a round trip through a version 14 message body.

The batch scan forwards `plan(all_files=True)` to the selected backend for
that call only. Ordinary reads on the same scan keep their projection.
Each backend obtains the authorization for its own scan. Both readers expose
`to_iterator(splits)`, `to_arrow(splits)` and `to_arrow_batch_reader(splits)`.
Both Arrow methods accept `parallelism` and `blob_parallelism` as keyword arguments.
`NativeScanContext` and `NativeReadContext` implement the SDK's `ScanContext`
and `ReadContext` protocols. They rebuild a native scan or reader on a worker
from the captured request. The SDK restores scan selectors and binds the
framework methods supplied by each reader context.
Restoring or closing either stream scan invalidates any
in-flight plan. A closed scan cannot be reopened.

Writer executors take an explicit identifier in `prepare_commit(identifier)`.
The public batch facade exposes only `prepare_commit()`, with a one-time guard;
the public stream facade requires `prepare_commit(identifier)`. These signatures
also apply to Native facades.
Invalid call arguments fail before either executor prepares files.
Public stream write, update and commit entry points normalize integer-like
commit identifiers to Java `long` / Rust `i64` before execution starts.
Write-column selections reject empty selections and duplicate names before
replacing the current configuration. Append writers keep one ordered write type
after their first effective write; empty batches and ignored events do not lock
it. Repeating the same selection is a no-op, while a different selection requires
a new writer, including after prepares or idle cleanup. Full-schema inputs are
projected to the selected columns by name. Selected Arrow inputs may also carry
routing/event fields while retaining the selected column order. Named-row
conversion encodes selected ordinary and inline reference fields before capturing
a bucket writer; encoding failures leave the configuration open. Dedicated live
Blob payloads are consumed only during execution, and unused payloads remain
untouched.
Blob consumers are captured per partition/bucket; changes apply to newly created
writers, and active writers retain their consumer across prepares. Idle writers
retire at the Java commit boundary, so reopening uses the current consumer.
Index build/drop requests bind partition
predicates to the partition layout and reject predicates containing
non-partition fields.

Both stream scans expose `plan()`, `checkpoint()`,
`restore(next_snapshot_id=None)`, `watermark()`,
`notify_checkpoint_complete(next_snapshot)`, `stream()`, `stream_sync()` and
`close()`. A plan call checks available snapshots once. Consumer progress is
persisted explicitly or after the caller resumes a yielded plan. Cancelling a
yielded plan preserves its unacknowledged consumer position. Snapshot gaps must
preserve the configured changelog sequence.

Row and Pandas inputs use the selected writer's routing columns and required
fields. The Rust writer uses its input schema to extract values from internal rows.
Writers and upserts share positional row conversion. Projected rows
read only selected and routing values. Python passes the same values through
bucket assignment and dedicated column writers. Python row conversion lives in
`execution/python/write/row_utils.py`. Rust accepts iterators of batches or rows directly.
Incremental row-ID updates share the same captured file groups and overlap
checks across Arrow and row inputs. Row updates read only the selected values.
Python upserts reuse named values for both updates and appends.
Rust processes input rows in chunks and discards superseded live BLOB references
when it compacts duplicate keys. Only winning rows open streams.
Python execution expands and sorts the target IDs and separates live BLOB
values. Native passes dictionaries or positional rows and their ID groups
to Rust. Rust reads only selected columns, encodes live BLOBs as needed and orders
matches within each file.
Arrow inputs for deletes, routing and file group selection reach Rust with
their original integer types and chunks. The Rust plan visits chunks in order
and groups selections across chunk boundaries. Rust returns group anchors or
worker plans directly, retaining the snapshot and captured grants. Python
execution prepares its own integer arrays for lookup. Rust update, delete
and shard writers reuse the sorted groups in a captured plan. Workers check
authorization and snapshot ownership again before using those groups.

Both shard updaters expose `arrow_reader()`, `update_by_arrow_batch(data)`,
`prepare_commit()` and `close()`. They track actual visible row IDs, require a
complete read/update cycle before preparation and preserve prepared files when
closed. This matters when deletion vectors hide physical rows. The selected
executor owns the reader, writer, pending batches and read/update cycle state. The Rust shard updater
returns a PyArrow reader and applies the read builder's output mapping for
nested paths, aliases and repeated fields.

The builder returns a commit or update from its own backend. Native updates
own their SDK handle and hold the selected columns there. Each call resolves
the current view unless the table explicitly pins a snapshot. Workers restore
the projection on their own handle. A distributed row-ID plan supplies its
own snapshot. Python updates and commits live under `execution/python/write`.
Both paths validate stream identifiers before consuming input.
The Rust routers carry their schema and routing settings through pickle,
including the bucket plan for postponed assignment.

The operation protocols do not imply identical backend capabilities. Python
Data Evolution reads still reject nested ROW field projections supported by
Rust. Native plans expose their counters directly through `Plan.stats()`.
Python collects counters and partition and bucket identities only during
`scan_with_stats()` and explain. Ordinary Python planning skips this extra
work to preserve planning concurrency.

## Failure and resource boundaries

The catalog or path factory selects the table implementation. The native
adapter requires a `RustTable`. An unsupported capability can be identified
before execution. A failed native plan, reader setup, write or commit must
propagate its error. Never retry the operation through another implementation.
Preserve prepared files when an outcome is uncertain. An
explicit `TableCommit.abort` remains for known abandoned, uncommitted files.

Close retained readers on completion, cancellation and failures. Cleanup errors
must not replace a primary read/conversion failure. Ray adapters close their
worker readers, and Torch prefetch producers observe cancellation while waiting
on a full queue. Python Vindex readers own their callback streams and close
them when initialization fails or the reader closes.

Tests cover process-isolated backend imports, public hooks and serialization,
empty results versus unsupported operations, source cleanup, fallback boundaries
and prevention of write replay or accidental deletion. Packaging tests check
that backend modules and framework integrations ship at their intended paths.
