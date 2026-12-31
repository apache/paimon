![Paimon](https://github.com/apache/paimon/blob/master/docs/static/paimon-simple.png)

[![License](https://img.shields.io/badge/license-Apache%202-4EB1BA.svg)](https://www.apache.org/licenses/LICENSE-2.0.html)

# PyPaimon

This PyPi package contains the Python APIs for using Paimon.

# Version

Pypaimon requires Python 3.6+.

Development builds on Python 3.10+ require the Rust bindings from the
[pinned revision and patches used by CI](../.github/workflows/ci-python.yml).
Install that wheel before installing PyPaimon. The published 0.6.0 RC2
wheel does not include all of these bindings.

On Python 3.10+, PyPaimon uses Rust by default for supported filesystem and
REST catalog operations, split planning, reads, writes, updates and commits.
To use Python, pass `"native.enabled": "false"` to `CatalogFactory.create()`
or `Table.from_path()`. Copies and branches keep the table's execution backend.
Older Python versions default to Python. If the Rust extension is missing or
an operation is unsupported, native execution raises an error. To use Python,
reopen the catalog or table with `native.enabled=false`. PyPaimon never
retries a failed native operation through the Python backend.

Use `table.tag_manager()`, `table.consumer_manager()`, `table.changelog_manager()`
and `table.branch_manager()` to share the table's backend and current branch.

`TagManager` and `ConsumerManager` are now abstract interfaces, like
`ChangelogManager`. Existing imports for type annotations and `isinstance`
checks still work. Replace direct calls to `TagManager(file_io, path, branch)`
and `ConsumerManager(file_io, path, branch)` with the corresponding methods
on a table opened on that branch. Use `table.file_io` for direct file access.
The consumer filename prefix is now `PythonConsumerManager.CONSUMER_PREFIX`.

If you only have a Python `FileIO`, use the Python implementations directly.
Each constructor takes the file I/O object, table path and an optional branch
that defaults to `main`.

```python
from pypaimon.execution.python.changelog_manager import PythonChangelogManager
from pypaimon.execution.python.consumer_manager import PythonConsumerManager
from pypaimon.execution.python.tag_manager import PythonTagManager

tags = PythonTagManager(file_io, path, branch)
consumers = PythonConsumerManager(file_io, path, branch)
changelogs = PythonChangelogManager(file_io, path, branch)
```

Python filesystem implementations live in `pypaimon.execution.python.filesystem`.
The documented `from pypaimon.filesystem.local_file_io import LocalFileIO`
import and the fsspec entry point `pypaimon.filesystem.pvfs` remain available.
`FileIO.get()` still creates a Python filesystem. Custom Python filesystems can
extend `PythonFileIO` from `pypaimon.execution.python.file_io` to inherit range
and BLOB reads, location parsing, atomic writes, file copies and format writers.

Pass table and catalog options as dictionaries as before. Declare custom
options with `ConfigOption` or `ConfigOptions.key()` from `pypaimon.common.options`.
Use a string or `Description(text)` for descriptions. Python catalog, FUSE,
filesystem and JDBC option classes live in `pypaimon.execution.python.common.options`.
For typed access to Python table settings, import `table_options` from
`pypaimon.execution.python.common` and use, for example,
`table.options.get(table_options.READ_BATCH_SIZE)`. Native execution passes
the original settings to Rust without loading those Python modules.

Python writers select new file locations in
`pypaimon.execution.python.common.external_path_provider`. For direct use,
call `ExternalPathProvider.for_bucket(table, partition, bucket)` for data files
and `IndexPathProvider(table)` for indexes.

For existing files, use `paths = table.path_factory()`. Both backends now
format typed partitions and escape directory names in
`paths.bucket_path(partition, bucket)` and `paths.relative_bucket_path(partition, bucket)`.
Drop the `canonical_partition` argument when migrating callers.
Use `table.metadata_reader().partition_spec(partition_row)` for unescaped values.
The former `global_index_path_factory()` calls become `paths.index_path()`
for the directory and `paths.index_file_path(index_file)` for a global index file.
For a bucket index, use `paths.bucket_index_path(partition, bucket, index_file)`.
Both file methods honor an explicit external location.

## Migrating index and management code

Use `table.metadata_reader().index_entries(snapshot, entry_filter)` in place of
`IndexFileHandler(table).scan(snapshot, entry_filter)`. Both arguments are
optional. Omit the snapshot to read the branch head or pass the captured
snapshot to inspect the same index manifest throughout a read. An explicit
`index_entries(None)` returns an empty list, even if a writer has since committed
to the branch. Pass `table.resolve_snapshot()` to inspect a pinned read view.

Create and drop global indexes on a fresh table handle for the target branch.
This also applies to `dry_run=True` and the explicit builders. A pinned view,
a time travel selector or an incremental scan cannot be used for these operations.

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

Local native calls to `create_global_index()` and `drop_global_index()` now
execute in Rust and still return file counts. For a separate commit, use
`GlobalIndexBuilder.build()` or `GlobalIndexDropper.build()` to obtain commit
messages. Ray builds also stage their outputs before the driver commits them.
Index commits can retry after an unrelated append. They still reject missing
source rows, changed indexed columns in Data Evolution tables and stale file
deletions. Set `commit.user-prefix` to label commits as `<prefix>_<uuid>`. A
low-level range vector reader now raises `ValueError` for zero or multiple files.

The package exports `create_global_index` and `drop_global_index` as functions
regardless of import order. Replace `import pypaimon.globalindex.create_global_index as m`
and `m.GlobalIndexBuilder` with a direct import. The same rule applies to drop.

```python
from pypaimon.globalindex import GlobalIndexBuilder, GlobalIndexDropper
from pypaimon.globalindex import create_global_index, drop_global_index
```

Direct imports such as
`from pypaimon.globalindex.create_global_index import GlobalIndexBuilder`
also work. Use `importlib.import_module("pypaimon.globalindex.create_global_index")`
when you need the module object.

For direct imports of Python writer internals, replace `pypaimon.index.dynamic_bucket`
with `pypaimon.execution.python.write.dynamic_bucket` for HASH index constants and
bucket validation. Import `resolve_bucket_snapshot` and `bucket_read_builder` from
`pypaimon.execution.python.write.bucket_metadata`. Use `MAX_DYNAMIC_BUCKETS - 1`
for the maximum bucket ID.

Permission and policy types, list request constructors, `with_page_token()`,
`to_dict()` and `from_dict()` retain their public interfaces. Paging returns
a copy of the same request type. Native permission and policy conversion
requires an SDK with `PermissionAssignment` and `DataPolicy`. The Java string
helpers moved from `pypaimon.management.java_string` to `pypaimon.common.java_string`.

## Predicates and execution backends

Pass predicates built with `new_predicate_builder()` to `with_filter()` as before.
For direct Python evaluation, import `evaluate`, `matches_stats` and
`predicate_to_arrow` from `pypaimon.execution.python.read.predicate`.
These functions take the predicate as their first argument and replace
`Predicate.test()`, `Predicate.test_by_simple_stats()` and `Predicate.to_arrow()`,
respectively.

Use `CatalogFactory` and table builders to select a backend. Code that needs
a concrete implementation can import it from `pypaimon.execution.python` or
`pypaimon.execution.native`. Internal module paths can change between releases.

Native writers and bucket routers accept chunked `pyarrow.Table` inputs directly.
Existing `RecordBatch` inputs and custom `write_arrow_batch` hooks are supported.
For row-ID updates, pass the scan plan directly to reuse the captured Rust splits.
A Native plan is immutable. To read an edited list, pass that list to the reader.

# Build

Run from `paimon-python/` with pip supporting dependency groups.

Normal build:

```shell
python -m pip install --group build
python -m build
```

Development build (editable installation with development dependencies):

```shell
python -m pip install -e . --group dev
python -m build
```

Both produce a source archive and wheel in `dist/`.

# OSS metadata commits

Install `pypaimon[oss]` (legacy PyArrow data access) or `pypaimon[jindo]`
(Jindo data access). Both include `oss2` for atomic metadata writes.
Configure `fs.oss.accessKeyId`, `fs.oss.accessKeySecret` and `fs.oss.endpoint`,
plus `fs.oss.securityToken` when using STS. An endpoint without a scheme uses
HTTPS for metadata writes. Credentials supplied only through an underlying
filesystem's credential provider must also be supplied through these options.

Metadata requests always use OSS Signature V4 for both AK and STS credentials,
independently of the Jindo data-access signer setting. Set `fs.oss.region` to the
bucket's region ID, such as `cn-hangzhou`. If unset, it is inferred from standard
`oss-<region>.aliyuncs.com` or `oss-<region>-internal.aliyuncs.com` endpoints.
Other endpoints, including acceleration endpoints, require an explicit region.

Atomic metadata PUTs also forward the OSS server-side encryption options, using
the same resolution as Java `OSSFileIO`:

| Option | Behavior |
| --- | --- |
| `fs.oss.server-side-encryption` | `AES256`, `KMS` or `SM4` (case-insensitive) |
| `fs.oss.server-side-encryption-key-id` | KMS key ID; implies `KMS` if the method is unset |
| `fs.oss.server-side-data-encryption` | `SM4` with `KMS`; implies `KMS` if the method is unset |
| `fs.oss.server-side-encryption-algorithm` | Legacy method fallback, used only if all three options above are unset |

The first three options reject blank values and invalid combinations before any
request is sent. If no encryption options are set, no encryption headers are
added and OSS applies the bucket's default policy. These settings cover the
atomic metadata PUT path; ordinary data writes still use the configured
PyArrow/Jindo filesystem and its encryption capabilities.

For `oss://` paths, `FileIO.get` selects `OssFileIO`, a thin `PyArrowFileIO`
subclass that overrides atomic creation. Filesystem initialization, path handling,
and ordinary PyArrow/Jindo file operations are inherited unchanged.
Use `FileIO.get(path, options)` or construct `OssFileIO` explicitly for OSS atomic
writes. REST token refresh and `ResolvingFileIO` also route atomic writes through
this implementation.

When the bucket is confirmed unversioned, `OssFileIO.try_to_write_atomic` uses a single OSS PUT
with `x-oss-forbid-overwrite=true`. Exactly one writer can create a given object;
`FileAlreadyExists` returns `False` so snapshot commits can retry. Other SDK errors
are raised as `OSError`, retaining their cause for diagnostics. A lost PUT response
is not retried by the SDK; the snapshot
commit loop checks the commit user and identifier before retrying.

The vendor SDK is an optional backend dependency, imported only for OSS atomic
writes. The common FileIO API and Paimon table format remain independent of it.
This implementation uses OSS-specific conditional creation; it does not provide
the same atomic-write capability for every object store.

Conditional creation requires a bucket that has **never enabled versioning**.
The first atomic write on each `OssFileIO` instance checks `GetBucketVersioning`
and caches the result, including the query-denied fallback. Concurrent first
writes may repeat the check and warning. Query errors other than `403 AccessDenied`
are not cached.
If versioning is Enabled/Suspended,
the state is unrecognized, or the query returns `403 AccessDenied`, the operation
logs a warning when caching the fallback and uses the inherited PyArrow/Jindo
temporary-file-and-rename path.
This preserves legacy writes without making version-query permission mandatory,
but the fallback does **not** guarantee safe concurrent commits. It also retains
the existing backend's encryption behavior rather than applying the conditional
PUT's OSS SSE headers. Invalid credentials, expired tokens, missing buckets, and
other query failures still propagate as errors.

Grant `oss:GetBucketVersioning` and keep versioning disabled to use conditional
creation. Keep bucket versioning and version-query permissions unchanged for the
instance's lifetime; recreate the FileIO after changing them. A configuration
change is not guaranteed to produce an error and can invalidate the conditional-write guarantee.

All concurrent writers must use conditional creation. Older Python clients or
other clients that overwrite snapshot objects can still overwrite a successful
commit. This change does not add conditional writes for other object stores.

# Row ID column updates

For a batch update of selected columns in a data-evolution table with row
tracking, pass an Arrow table containing `_ROW_ID` and the columns to update.
Create the updater and committer from the same builder so they share a commit
user:

```python
builder = table.new_batch_write_builder()
updater = builder.new_update().new_update_by_row_id()
messages = updater.update_columns(updates, ["name"])
commit = builder.new_commit()
try:
    commit.commit(messages)
finally:
    commit.close()
```

For stream updates, use `table.new_stream_write_builder()` and pass the stream
commit identifier to `new_update().new_update_by_row_id(commit_identifier)`.

# Multimodal column enrichment

Multimodal Data Evolution tables provide column-enrichment methods:

```python
# labels is a typed Arrow table containing sample_id and the columns to fill.
# New columns are added automatically; existing media columns retain their files.
result = table.merge_columns(labels, on="sample_id")

# Compute new nullable columns from selected inputs, in input row order.
result = table.add_columns(
    schema=feature_schema, inputs=["image"], fn=compute_features, batch_size=128)

# Without fn, only the schema is changed; existing rows read as NULL.
result = table.add_columns(schema=nullable_columns)

# Fill existing columns, or recompute them after changing the model.
result = table.compute_columns(
    ["embedding"], inputs=["image"], fn=compute_embeddings, batch_size=128)

# Import external annotations carrying _ROW_ID and existing output columns.
result = table.update_columns_by_row_id(annotations, columns=["label"])
```

`table` is a `pypaimon.multimodal.MultimodalTable`. `merge_columns` uses ordinary
update-only MERGE semantics: unmatched source rows are ignored, NULL keys do not
match, and one source row can update multiple target rows. Multiple source rows
matching the same target row are rejected by the MERGE executor. Key type
conversion follows `merge`.
Outputs must have the declared/existing types. A fixed-size Arrow list declares
a VECTOR column, for example `pa.list_(pa.float32(), 768)` for an embedding.

These methods require a current full-table view and a single writer during the
operation. `add_columns` with `fn` and `compute_columns` support `execution="ray"`
with `pypaimon[ray]` installed. `concurrency` caps the number of shards and
`ray_remote_args` configures task resources. The driver commits the backfill
after all workers succeed. For `add_columns`, task definition and static
resource checks run before schema publication. Ray can still reject placement
group constraints during submission, and workers can fail during execution.
There are no automatic retries.
`compute_columns` requires existing, non-partition output columns and never
changes the schema. It uses the table's output types and nullability. Every call
computes all visible rows, including rows with existing values. Use `replace_video`
for video-frame outputs. Inputs may also be outputs; reads use the source snapshot.
`add_columns` and `compute_columns` read only their inputs, materializing ordinary
BLOB inputs as bytes; video-frame columns keep their descriptor semantics.
Function calls have at most
`batch_size` rows; outputs are buffered per original file group before writing.
`merge_columns` materializes the source as an Arrow table and delegates target
matching and updates to the standard MERGE backend. Supported routes use native
MERGE when the catalog uses Rust and the table supports the operation.
Local `add_columns` and `compute_columns` can use the native shard reader and
writer; their `fn` runs in Python.

`update_columns_by_row_id(data, *, columns)` accepts one Arrow Table and requires
an explicit output column name or sequence of names. The input must contain
`_ROW_ID` and each selected column exactly once. Extra input columns are ignored
and cannot overwrite the corresponding current table values. `_ROW_ID` must contain
unique, non-NULL, non-negative integers representable as int64. Every ID must
identify a visible row in the captured snapshot; missing or deleted IDs reject
the entire call before writing. Input order does not affect matching. Outputs
must be existing, non-partition columns with the table's types and nullability;
use `replace_video` for video-frame outputs. Omitted rows keep their values and
untouched columns retain their files. The method uses the standard Python/native
row-ID update backend and commits all updates together. Empty input creates no
snapshot. A schema mismatch with the current target branch is rejected before
writing; reopen the table after schema changes or copying to a branch with a
different schema. It does not insert rows, add columns, remap
historical IDs, or check whether external results are stale.

Rollback followed by a new append can reuse both row IDs and numeric snapshot
IDs. Discard pending annotations from the rolled-back history before writeback;
a matching numeric snapshot ID alone does not prove that they remain valid.

`ColumnUpdateResult` reports `updated_rows`, `added_columns`, `source_snapshot_id`,
`snapshot_id`, and `schema_id`. `updated_rows` is the backfilled row count for
`add_columns` (zero for schema-only additions) and `compute_columns`, and `None`
for `merge_columns`. `update_columns_by_row_id` returns the input row count in
`updated_rows`. Both it and `compute_columns` always return `added_columns=()`.
Schema publication and data
commit are separate. A schema-only call does not create a data snapshot.
Failures during publication or data preparation raise `ColumnUpdateError` with `phase`,
`schema_changed`, `schema_id`, `source_snapshot_id`, and `commit_outcome`;
the original exception remains in `__cause__`. New columns can remain visible as
NULL after failed computation. If schema publication or data commit has an
unknown outcome, inspect the table before retrying. Prepared files are preserved
on failure and may require ordinary orphan-file maintenance.

See [Multimodal Column Enrichment](../docs/docs/pypaimon/multimodal-tables.mdx#column-enrichment) for a
complete example and the column update contract.

# Parquet page-index reads

For row-tracking tables with a Parquet OffsetIndex, PyPaimon can read a
contiguous `_ROW_ID` range, including standard VARIANT columns, without decoding
the full row group. This is enabled by default and can be disabled with the table
option:

```python
table = table.copy({"parquet.filter.columnindex.enabled": "false"})
```

Unsupported reads use the normal path. Reading fewer bytes may require more
object-store requests.

# Catalog and table execution

`CatalogFactory.create()` selects the backend once. Native filesystem and REST
catalogs return a single `RustTable` implementation for ordinary Paimon, Format
and Object tables. Copies share the Rust catalog client and FileIO. To use
Python execution, create a separate catalog with `native.enabled=false`.

Use the same read builder for all three table types. Pass the plan directly to
the reader or call `plan.splits()` to distribute work across readers.
Native scans return a `pypaimon_rust.Plan` containing read-only
`pypaimon_rust.Split` objects. Python scans return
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

Object tables are read-only. Format tables stage files until the batch
committer publishes them. Transfer prepared messages between workers with
pickle and call `commit()` or `abort()` on the corresponding write builder's
committer. Closing the writer alone does not publish the files.

# Native write and commit

PyPaimon writes Arrow batches through `pypaimon-rust` by default on Python 3.10+.

```python
builder = table.new_batch_write_builder()
writer, commit = builder.new_write(), builder.new_commit()
try:
    writer.write_arrow(data)
    commit.commit(writer.prepare_commit())
finally:
    writer.close()
    commit.close()
```

The native writer returns ordinary PyPaimon commit messages. Batch overwrite and
reusable stream writers retain the builder's commit user and identifier. Native
write supports Parquet append, primary-key and data-evolution tables, including
top-level scalar BLOB Arrow columns. The filesystem and REST catalogs and
`Table.from_path()` use the same native write and commit path. A writer keeps
its backend for its lifetime. Errors during a write propagate to the caller.

For primary-key Row writes, `rowkind.field` takes precedence over the object's `RowKind`; otherwise the object event is preserved. Plain Arrow input defaults to INSERT. Both Python and native writers apply `ignore-delete` and `ignore-update-before` before routing object rows.

Set `primary-key.nullable=true` when creating a primary-key table to allow NULL
keys, including keys declared NOT NULL in the input schema. Both writers merge
NULL keys using null-safe equality and restore their dynamic bucket assignments
across restarts. SQL `MERGE ON` retains ordinary equality: a NULL in any join-key
column does not match another NULL.

Batch and stream `merge_into` also use Rust core for eligible data-evolution
Parquet tables when `native.enabled=true`. Existing `WhenMatched` and
`WhenNotMatched` clauses accept Arrow/pandas input, Paimon table sources, or
self-merge on `_ROW_ID`.
Core pins the target snapshot, matches keys, selects the first satisfied clause
and prepares updates, deletion vectors and inserts. SQL conditions, including
subqueries, execute in the Rust DataFusion adapter; Python transports the
normalized clauses and returned commit messages. Conditional MERGE requires
Python 3.10+ and the existing `pypaimon[sql]` extra, which installs both Python
DataFusion and `pypaimon-rust`. Shared clause validation checks that dependency
before native execution. NULL keys do not match.
Multiple source rows matching a target are rejected before action conditions,
except for a sole unconditional DELETE, following Paimon Spark MERGE.
For table sources, core independently pins the selected source branch/snapshot
and reads only keys and referenced columns. Append and primary-key sources do
not require data evolution. Source scan options select the same point in time
on Python and native paths. Numeric `incremental-between-timestamp` source
windows are resolved and read by core. Non-REST Blob views
requiring catalog resolution and packed-video inserts use the Python path
selected before native execution starts. Native failures propagate without
Python retry or deleting files from earlier prepared actions.

A source object's captured snapshot is preserved, including a fixed empty
view or retained snapshot metadata. Current main-branch REST table sources
with `query-auth.enabled=true` also use core when the catalog returns no row
filter or column mask. Core requests authorization for every source column,
even for a key-only DELETE, and refreshes it for each MERGE. A restricted or
denied source fails before target actions, as with Python's `plan_all`.

Python and native writers use Java's escaped partition directories for data,
changelog, Blob and row sidecar files, including external locations. Both
planners, file-range metadata, commit callbacks and explicit aborts use the same
path rules. Row sidecar reads resolve that path even when the primary file is
unavailable.

MAP columns configured with `fields.<name>.map.storage-layout=shared-shredding`
also use native Parquet writes and data-evolution updates, including predicate
updates and upserts. Rust applies Java's `plain`, `sequential` and `lru` column
placement policies (`lru` by default), and adapts the physical column count
between completed files. Files remain readable by the Python reader, including
literal MAP-key projections. Shared-shredding requires `none`, `lz4` or `zstd`
compression.

Primary-key dynamic buckets (`bucket=-1`, with partition fields included in the
primary key) also support native writes. HASH indexes are restored across writer
restarts; `dynamic-bucket.max-buckets` bounds bucket growth and reuses existing
buckets after that limit. Dynamic buckets use the trimmed primary key, so
`bucket-key` must not be configured. As in Java, each bucket must have one writer
owner: a HASH ADD replaces the complete previous index and does not carry a
concurrent-writer baseline. Partitions with existing data but missing HASH indexes
must be rewritten before incremental writes.

Cross-partition primary keys (`bucket=-1`, with some partition columns outside
of the primary key) also support native writes. Rust rebuilds the global index
from live rows on writer startup and preserves the full primary key. Deduplicate
moves a key by deleting its old location; first-row keeps its first partition;
partial-update and aggregation apply changes in the existing partition, matching
Java. Use one writer owner for the global key space. Index TTL is not supported,
and `sequence.field` and `bucket-key` are invalid for this mode. The Python writer
does not implement cross-partition routing, so this mode requires the native runtime.

Ordinary postpone writes (`bucket=-2`) support native Parquet deduplicate writes
without BLOB columns. Pending files retain input order, row kinds and duplicates, and
roll at a batch boundary after reaching `target-file-row-num`. Normal scans expose
only real buckets after deferred bucket assignment.

The fixed-bucket postpone builder uses native Parquet writes for deduplicate,
first-row, partial-update and aggregation when supplied with a shared bucket plan
or `postpone.default-bucket-num`. The default count is used exactly, without
rounding or applying the inference limit. Append reuses each existing partition's
bucket count; overwrite uses the new count for overwritten partitions. Pending
files may coexist with real buckets and remain available for later assignment.

```python
from pypaimon.write.postpone_bucket import PostponeBucketPlan

# A driver can serialize this small plan and give it to every worker.
plan = PostponeBucketPlan({("2026-10-01",): 3, ("2026-10-02",): 5})
builder = table.new_postpone_fixed_bucket_write_builder().with_bucket_plan(plan)
writer = builder.new_write()
try:
    writer.write_arrow(arrow_table)
    messages = writer.prepare_commit()
finally:
    writer.close()
builder.new_commit().commit(messages)
```

All rows for one partition/bucket must have one writer owner. Python and native
committers reject overlapping owners or writes that became stale after their
baseline snapshot. Different real buckets and pending files can be appended
concurrently. Overwrite detects concurrent changes to any overwritten partition.
A shared plan must cover every input partition; a configured default does not
fill missing entries in an explicit plan. Ray workers use native routing and
writing with the driver's shared plan.

Local automatic size estimation still uses the Python planner. Fixed-bucket
native writes currently exclude BLOB and deletion-vector tables. They do not
perform staging, compaction or automatic rescaling of existing partitions.

Native writes honor `data-file.path-directory` and the configured
`data-file.external-paths` strategy. Existing files keep their recorded locations
when the write destinations change. Python and native readers and committers
can exchange these files, including external data files and their index sidecars.

BLOB Arrow values may contain payload bytes or serialized descriptors. Fields
listed in `blob-descriptor-field` remain inline and require descriptors. HTTP(S)
references use decoded response streams, including gzip and deflate. Blob
files roll by payload size, independently of the normal Parquet files. The
native writer accepts Python Blob objects via the row API and supports custom
streams and URI readers.

For file-store tables, native writers and update operations return read-only
`pypaimon_rust.CommitMessage` objects. Pass them directly to `commit()` or
`abort()`. They can also be pickled for transfer between workers. Use
`message.written_files()` for file names, row counts and sizes, or
`message.new_files_increment().new_files()` for full native file metadata.
Python execution continues to produce mutable Python commit messages.

A successful `prepare_commit()` transfers file ownership to the caller.
Writer `abort()` and `close()` preserve those prepared files and may clean only
outputs still owned by the writer. Explicit `commit.abort(messages)` deletes
newly written data, changelog, sidecars and added indexes, matching Java's
Paimon Table committer. Call it only when those messages are known to be
uncommitted and will never be submitted. Never call it after a commit with an
unknown outcome: publication may have succeeded before its response failed.
Internal failure paths preserve prepared files instead of calling commit abort.

# REST commit leases

On a REST table with `rest.commit.lock-enabled=true`, a writer can opt in
to acquiring a commit lease when retrying snapshot publication:

```python
retrying_table = table.copy({"rest.commit.retry-acquire-lock": "true"})
builder = retrying_table.new_batch_write_builder()
```

The first publication is optimistic. On retry, the writer acquires the lease
before refreshing the snapshot and preparing the next publication. It renews
the lease during preparation and releases it after the attempt. Busy responses
share the commit retry and timeout budgets. Use a distinct commit user per
concurrent writer. Rust handles lease acquisition for native commits.

# Native commit

PyPaimon can submit append and batch overwrite commits through Rust.

```python
builder = table.new_batch_write_builder()
writer, commit = builder.new_write(), builder.new_commit()
try:
    writer.write_arrow(data)
    commit.commit(writer.prepare_commit())
finally:
    writer.close()
    commit.close()
```

The native writer and committer exchange standard commit messages using the
Java v14 wire format. Batch append commits honor `snapshot.ignore-empty-commit`.
Stream commits publish empty checkpoints with their identifier and snapshot
properties so recovery can track progress even when no records arrive.
Explicit abort also supports native cleanup of uncommitted files.

For batch overwrite, configure the Python builder as usual:

```python
builder = table.new_batch_write_builder().overwrite({"pt": "2026-09-22"})
```

Overwrite preserves the Python commit user and follows the table's
`dynamic-partition-overwrite` option. Dynamic overwrite replaces only partitions
present in the messages and does nothing for empty input. Static overwrite
replaces partitions matching the spec, including for empty input; an empty spec
matches the whole table. Empty overwrite of an unpartitioned table truncates it.
Static and unpartitioned overwrite record an OVERWRITE snapshot even when no
files match, following Java; this also applies when the operation uses Python.

Overwrite is configured only through `BatchWriteBuilder`, following Java's
batch/stream API split. `StreamWriteBuilder` does not expose overwrite.

Native commits support filesystem and REST catalogs, including tables loaded
by path. Rust validates written field IDs against the current schema on each
Data Evolution commit attempt, including files that retain their row IDs.
Compact increments remain unsupported by both committers.

A native commit error propagates to the caller. Preserve the files until the
publication outcome is known.

# Native scan planning

PyPaimon plans splits with `pypaimon-rust` by default on Python 3.10+.

```python
builder = table.new_read_builder()
plan = builder.new_scan().plan()
rows = builder.new_read().to_arrow(plan)
explanation = builder.explain()
print(explanation.native_planned)
```

Pass the plan directly to `to_arrow()`, `to_arrow_batch_reader()` or
`to_iterator()`. Native execution can then read and pickle the plan without
building a Python object for each split. All three methods also accept
`plan.splits()`. On Native, each call returns a fresh list. Use `plan[:1]` to
read the first split, or pass an edited list directly to the reader. For
row-range selection on file-store tables, use `with_row_ranges()` before planning.

Native plans preserve `plan.snapshot_id()` even when pruning removes every
split. Python plans keep the `plan.snapshot_id` attribute and their mutable
split list. Both planners support `plan, stats = builder.new_scan().scan_with_stats()`.

Use `plan.stats().to_dict()` for the Rust planning counters. The same counters
are available through `explanation.planning_counters`. Rust retains early
manifest, sidecar and LIMIT optimizations and applies LIMIT after shard or
slice selection. Slicing a plan, balancing work with `plan.split_by_size(n)`
and selecting row-ID groups preserve the original planning work and snapshot.
Split, file and byte totals reflect each selection.

Fixed-bucket Native planning also handles ORs of equality/IN predicates,
intersects repeated key constraints, and specializes predicates per partition.
It follows Java's 1000-candidate combination limit and keeps scans conservative
when a predicate cannot determine buckets. Masked fields do not drive raw-value
bucket pruning.

Use the same table for planning and reading.

```python
builder = table.new_read_builder().with_projection(["id", "name"])
plan = builder.new_scan().plan()
rows = builder.new_read().to_arrow(plan)
```

Native reads return PyArrow batches through the Arrow C Data interface.
Rust reconstructs splits refined by Python index or shuffle logic through
the stable split contract. For Data Evolution tables with row tracking,
map-style Torch datasets can use row-ID lookup with nested projections,
aliases and row-kind output. The lookup preserves order and repeated indices.
Public builders and table APIs delegate to implementations under
`pypaimon.execution.python` and `pypaimon.execution.native`. Shared plans,
splits, schemas and commit messages remain independent of either backend.
Python scanners, search readers and committers are initialized only when Python
execution is selected. Index execution lives under these implementation
directories too; public index APIs, results and file formats remain shared.
See the [execution layout](pypaimon/execution/README.md) for the backend
selection rules. Rust evaluates authorization captured by a native plan.
Custom Python authorization policies require a Python catalog.
For both materialized
`to_arrow()` and streaming `to_arrow_batch_reader()` reads, the effective split
parallelism (the method argument, `read.parallelism`, or the automatic default)
is executed by Rust Core. Core owns byte-balanced split groups, bounded
prefetch, the shared row limit and cancellation. The Rust reader's `ordered`
argument defaults to `False`. PyPaimon requests `ordered=True` for materialized
reads, emitting groups in supplied split order; streaming reads use
`ordered=False` and emit batches as groups become ready. Both modes retain each
split reader's row order.
Ordered parallel reads disable background Parquet row-group prefetch to prevent
later groups from holding scheduling permits needed by earlier groups; split
workers still read concurrently.
An unfiltered row limit also caps reader fan-out to avoid speculative work.
The split scheduler buffers at most one batch per worker, and closing the batch
reader interrupts native reads that are still in flight. Limited BLOB reads visit
splits lazily with the remaining quota, before resolving output payloads. Reader setup, I/O and data
errors propagate to the caller.

`to_iterator()` also uses Native reads when enabled, yielding the existing
reusable `InternalRow` view with its row kind, BLOB and VECTOR accessors. It
visits splits serially and shares one row limit across them. Close the iterator
when stopping before exhaustion to release its current Native reader.

Batch reads support `scan.mode=latest` and `latest-full` for the latest complete
snapshot, and `from-snapshot-full` with `scan.snapshot-id` for a selected complete
snapshot. The same modes apply when a Paimon table is the source of `merge_into`.
These batch semantics follow Java; streaming startup policies are separate.

Native planning, reading, writing, updating and committing use the matching
`pypaimon-rust` release directly, without API probes or compatibility paths for
older extensions. Install the companion release when upgrading PyPaimon.
Filesystem tables and tables opened with `Table.from_path()` keep their resolved
schema, FileIO and read options across copies. Use `copy()` for table read options.
JDBC catalogs use the Rust catalog by default on Python 3.10+. Set
`native.enabled=false` to continue using Python DB-API drivers. Calling
`FileStoreTable.from_path()` selects Python directly.
REST tables use `Table.copy_with_resolved_schema()` to preserve the same schema
and option semantics, including branches whose schemas are catalog-managed.
Matching REST tables retain the native environment across scans and read-option
copies, preserving FileIO caches. Worker deserialization creates a fresh environment.
The native table retains REST credentials, token refresh and catalog snapshot
resolution. Database and table names containing dots are passed as separate
identifier components. REST snapshot results (including empty results) take precedence over
filesystem snapshots. REST errors, including HTTP 501, are propagated as in Java.
Rust FileIO supports the existing REST FUSE options (`fuse.enabled`, `fuse.root`,
`fuse.mode` and `fuse.validation-mode`). It resolves and validates the mount,
including historical reads, without requesting cloud credentials for mounted data.
Native planning and reads require a FUSE mount consistent with the catalog
and a supported FileIO implementation. Select `native.enabled=false` when
using a custom Python FileIO or a Python-only catalog loader.

For Data Evolution tables, use `builder.new_scan().with_row_ranges(ranges).plan()`.
The scan captures the range endpoints when configured. Call `with_row_ranges()`
again to replace the selection. An empty list selects no rows.
Watermark time travel and branch reads are supported; the resolved branch is
checked before planning. Deletion-vector scans use schema-aware decoding of
index manifests. Index paths follow
Java: an explicit external path takes precedence; otherwise
`index-file-in-data-file-dir` selects the bucket or table index directory.
Bucket paths use the partition field types and `partition.legacy-name` to match
Java formatting, including timestamp precision and different JVM float spellings.
Python bucket-index writes use Java partition paths. Explicit paths identify
external files and floating partition directories whose spelling depends on the
JDK version. Missing bucket indexes fail instead of searching Python layouts.

Append scans support `with_shard()` and `with_slice()`, which plan positional
selection directly into native-readable splits; primary-key
scans support bucket-based `with_shard()`. Both append and data-evolution position
selection require the binding's `TableScan.with_row_position_slice()` and
`with_row_position_shard()`. Ordinary append positions follow the stats-pruned
split/file order, while Data Evolution assigns positions before group pruning.
Selection occurs before reader filtering and deletion vectors, so surviving row
counts can differ between shards. Limits are applied after shard/slice selection.

Rust plans batch windows specified by snapshot IDs, tags or timestamps.
For `incremental-between-timestamp`, the start is exclusive and the end
is inclusive. Equal timestamp bounds produce an empty result.
`scan.mode=latest-delta` reads the latest delta manifest. Creation-time
windows and latest-delta scans on Data Evolution tables return only the
selected files. Columns missing from those files read as null.
AUTO selects physical changelog files when a changelog producer is configured;
each split carries the selected ending snapshot ID. Numeric bounds use signed
64-bit milliseconds and Java's integer syntax. Continuous streaming uses the same native path for initial
and delta frames. When `changelog-producer` is enabled, follow-up frames request
Rust's explicit `changelog` mode and read the physical changelog manifests.
Range-based incremental scans skip OVERWRITE snapshots.
Like Java, readers retain physical change events, including repeated primary
keys and retracts across commits. They do not merge the window into a final
table state or apply endpoint deletion vectors or global indexes. The ending
snapshot still supplies plan metadata.

`scan.version` supports tags, snapshot IDs and `watermark-<value>`, resolving tags
first and using the historical schema. Ordinary postpone-bucket batch scans can
use native planning and exclude pending files in negative buckets.

Dynamic and cross-partition primary-key buckets support native planning, including
bucket sharding. Cross-partition key migration is maintained by the writer's index.
Batch first-row scans follow Java and exclude un-compacted level-0 files; they can
use native planning. With deletion vectors, batch scans exclude level 0 unless
`deletion-vectors.merge-on-read=true`, in which case overlapping key ranges stay
together when they include L0 and require reader-side merging. Fully materialized
DV files across levels use raw splits, including first-row clustering tables.
First-row L0 runs and ordered materialized files can use native planning and
merge reads together. As in Java, files entering the PK merge reader must be
ordered by primary key. Readers preserve physical row positions until deletion
vectors are applied, then evaluate residual predicates after merging.
Write scans and incremental scans retain level 0.

Append and data-evolution chunk shuffle use Rust file and deletion-vector planning.
Rust also performs live-row chunk sizing, seeded shuffle order and balanced
worker assignment, so the same seed selects the same chunks with either planner.
Projection does not remove aligned column files before chunk construction.
Chunk shuffle supports partition predicates, deletion vectors and timestamp
incremental scans; its existing restrictions on limits, slices, row ranges and
global-index results still apply.

Scored global-index results on data-evolution append tables use native row-range
planning; Python attaches scores to the selected ranges and reads the data.
Primary-key sorted indexes refine native batch splits in Rust core, preserving
merge-required splits and the selected snapshot.

Standard REST query authorization, historical and branch reads, and precomputed
primary-key global-index results use Rust planning. Rules are validated against
the current catalog schema and bound to the historical field IDs and names.
Older data files may retain statistics for dropped columns, as in Java.
Python-planned and transported authorized splits can use the native reader after
live REST authorization and snapshot-file, deletion-vector and merge-group
validation. Transported metadata never supplies a live grant. If the current grant
is incompatible with the captured plan, the native read fails.
Continuous streaming delegates planning and resume state to Rust core.
`TableScan.plan_all()` returns a split plan including L0 and every data-evolution column file,
retaining scan filters and limits and requiring unrestricted query authorization.
Writer restore, overwrite and index construction use this entrypoint and delegate
planning to Rust core when Native planning is enabled.
Binary partition keys use UTF-8 text and normal partition escaping in both
`partition.legacy-name` modes, matching Java. This makes repeated writes to the
same binary value use a stable directory.

# Coalesced BLOB reads

FileIO merges nearby BLOB ranges before reading. Set
`file-io.read-coalesce.max-gap` and `file-io.read-coalesce.max-block` in the
catalog or connection options to tune the 1 MiB and 8 MiB defaults:

```python
import pypaimon.multimodal as pmm

connection = pmm.connect(options={
    "warehouse": "/tmp/warehouse",
    "file-io.read-coalesce.max-gap": "64 kb",
    "file-io.read-coalesce.max-block": "16 mb",
})
```

`max-block` constrains coalescing, but does not split an individual BLOB range.
A single read can therefore exceed this value.

# Load LeRobot Dataset v3

Install the optional dependency, then import a local directory, FileIO URI, or
Hugging Face repository:

```commandline
pip install 'pypaimon[lerobot]'
```

```python
import pypaimon.multimodal as pmm

connection = pmm.connect(options={"warehouse": "/tmp/warehouse"})
connection.load_from_lerobot(
    "robot_data",
    "/data/lerobot_dataset",
)
```

The source dataset must be non-empty. Its schema comes from `meta/info.json`.
Each frame becomes one row; media uses BLOB columns. The supplied name is the
table-group prefix: `robot_data` creates three tables, `robot_data_frames`,
`robot_data_episodes`, and `robot_data_datasets`. They store frames, Episode
metadata, and source dataset metadata, respectively.

`robot_data_datasets` stores one row per source, including `info`, `stats`,
`tasks`, and `subtasks`. The task/subtask fields map source-local IDs to text.
`info` and `stats` are JSON strings; decode them with `json.loads`. `stats` is
null when the source has no statistics.

Pass an ordered source list to merge multiple datasets into the same three
tables. Frames and Episodes retain source-local indices and use `dataset_index`
to reference `_datasets.index`.
See the [LeRobot data model](../docs/docs/pypaimon/lerobot.md#data-model) for the
field definitions, native file mapping, and single-source schema differences.

Before training, pause writes and create a shared tag:

```python
connection.create_lerobot_tag("robot_data", "train-2026-09-07")
frames = connection.get_table("robot_data_frames").scan(
    tag_name="train-2026-09-07").to_arrow()
```

Read every metadata component with the same tag. Use the tag only after creation
succeeds; cross-table tagging is not atomic. Alternatively, pass `tag_name` to
`load_from_lerobot` to tag the imported snapshots immediately.

# HDF5 to multimodal tables

HDF5 loading requires Python 3.8 or newer. Install the optional dependency and
create the target multimodal table before loading local or remote HDF5 files as
one or more Arrow batches:

```commandline
pip install 'pypaimon[hdf5,vortex]'
```

```python
import pyarrow as pa
import pypaimon.multimodal as pmm

EMBEDDING_VECTOR_TYPE = pa.list_(pa.float32(), 3)
IMAGE_BLOB_TYPE = pa.large_binary()

schema = pa.schema([
    pa.field("episode_id", pa.string(), nullable=False),
    pa.field("frame_index", pa.int32(), nullable=False),
    # Arrow fixed-size lists map to Paimon VECTOR columns.
    pa.field("embedding", EMBEDDING_VECTOR_TYPE, nullable=False),
    # Arrow binary and large-binary values map to Paimon BLOB columns.
    pa.field("image", IMAGE_BLOB_TYPE),
])


def transform(h5, source):
    episode_id = source.stem
    for begin in range(0, len(h5["embedding"]), 128):
        end = min(begin + 128, len(h5["embedding"]))
        yield pa.RecordBatch.from_pydict({
            "episode_id": [episode_id] * (end - begin),
            "frame_index": list(range(begin, end)),
            "embedding": h5["embedding"][begin:end].tolist(),
            "image": [bytes(value) for value in h5["image"][begin:end]],
        }, schema=schema)

connection = pmm.connect(options={"warehouse": "/tmp/warehouse"})
frames = connection.create_table(
    "frames",
    schema=schema,
)
result = connection.load_from_hdf5(
    "frames", "/data/episodes", transform=transform)
print(result.file_count, result.batch_count, result.row_count, result.snapshot_id)
```

`load_from_hdf5` accepts one `.h5`/`.hdf5` file, an iterable of paths, or
directories that are searched recursively. Paths are resolved, duplicate
files within the call are removed, and the remaining files are processed in
sorted order. Every yielded batch must have exactly the target columns and be
safely convertible to the table schema; missing or extra columns, nulls for
non-nullable fields, incompatible types, and invalid fixed-size vector lengths
fail the call.

Remote `hdfs://`, `viewfs://`, `oss://`, `s3://`, and `gs://` sources use
PyPaimon's FileIO abstraction. Pass source-only credentials and endpoints via
`source_options={"fs.oss.endpoint": "...", ...}`; target warehouse FileIO
settings are deliberately not reused. h5py reads the seekable FileIO stream
directly without a local temporary download. Legacy OSS with PyArrow before 16
supports explicit files but requires Jindo or a newer PyArrow for recursive
directory discovery. In transforms, `source.local_path` returns a decoded
`Path` for local sources (including spaces and Unicode) and `None` for remote
sources.

An empty path iterable or an existing directory without HDF5 files returns
zero counts and `snapshot_id=None` without creating a writer or snapshot.
Nonexistent paths, unsupported file suffixes, and discovered files whose
transform produces no rows remain errors.

All files in one call use one writer and one commit, so success creates one
snapshot. The API is append-only: it does not add provenance columns, keep a
source ledger, skip files, or detect drift. Repeating the same call appends the
rows again. It is not retry-safe because an exception from the commit can have
an unknown result; inspect table state before deciding whether to retry.

# ROSBag to multimodal tables

ROSBag loading requires Python 3.10 or newer:

```commandline
pip install 'pypaimon[rosbag]'
```

Create the target table, then map ROS messages with a user transform:

```python
import pyarrow as pa


schema = pa.schema([
    pa.field("source", pa.string(), nullable=False),
    pa.field("timestamp", pa.int64(), nullable=False),
    pa.field("value", pa.string(), nullable=False),
])
connection.create_table("messages", schema=schema)


def transform(reader, source):
    rows = []
    for connection, timestamp, rawdata in reader.messages():
        message = reader.deserialize(rawdata, connection.msgtype)
        rows.append({
            "source": source.name,
            "timestamp": timestamp,
            "value": message.data,
        })
    return pa.Table.from_pylist(rows)

result = connection.load_from_rosbag(
    "messages",
    "s3://robot-data/recordings",
    transform=transform,
    source_options={"fs.s3.endpoint": "https://s3.example.com"},
)
```

ROS1 `.bag`, ROS2 SQLite3/MCAP directories, and standalone ROS2 `.mcap`
files are supported. OSS, S3, HDFS, ViewFS, and GCS URI sources use FileIO
and are copied in bounded chunks to a local temporary directory because
`rosbags` requires local paths. Standalone `.db3` files are rejected by
default; `allow_storage_fragment=True` imports the one SQLite fragment without
claiming that the complete recording is present.

Every source is scanned to EOF before its transform runs. Transform output is
strictly checked against the target Arrow schema and stored in a temporary
Arrow IPC file. Paimon writers are created only after every source passes, so
source, transform, and schema errors do not create Paimon data files. This
front-loaded validation reads each recording twice and requires temporary disk
space. A successful call commits all sources in one snapshot.

Ray uses the same validation contract. Install both extras and call
`pypaimon.ray.load_from_rosbag`; transformed output is fully materialized in
Ray before `write_paimon` starts:

```commandline
pip install 'pypaimon[ray,rosbag]'
```

# HDFS without a local Hadoop install

`pypaimon` supports HDFS through a pure-protocol client based on
[`hdfs-native`](https://github.com/Kimahriman/hdfs-native) (Rust + PyO3).
Use it when you want HDFS access **without** installing Hadoop, a JDK,
`libhdfs`, or wrestling with `CLASSPATH` / `LD_LIBRARY_PATH`.

Install with the optional extra:

```commandline
pip install 'pypaimon[hdfs]'
```

The native backend requires **Python 3.10+** (and is unavailable on Windows).
On older interpreters the extra is skipped, so `pypaimon` still installs — keep
using the legacy `pyarrow` (`libhdfs`/JVM) backend there via
`hdfs.client.impl=pyarrow`.

For `hdfs://` and `viewfs://` URIs this backend is now the default.
Switch back to the legacy `libhdfs` (JNI) path with:

```python
catalog = CatalogFactory.create({
    "warehouse": "hdfs://ns1/warehouse",
    "hdfs.client.impl": "pyarrow",   # default: "native"
})
```

## Sourcing the cluster wiring

The client still needs to know about NameNode addresses, HA failover
groups, and `viewfs` mount tables. Three options:

1. **Local xml** — set `HADOOP_CONF_DIR` (or the `hdfs.conf-dir` option)
   to a directory containing `core-site.xml` / `hdfs-site.xml`. Only the
   xml is required; no Hadoop binaries or JDK.

2. **Catalog options (REST-friendly)** — pass the original Hadoop
   key/values directly in catalog options. Keys with prefixes `dfs.`,
   `fs.`, `hadoop.`, `ipc.`, `io.` are forwarded as-is. A REST catalog
   can deliver these in its response, giving a fully zero-file client
   experience:

   ```python
   CatalogFactory.create({
       "warehouse": "viewfs://cluster/prod/warehouse",
       "dfs.nameservices": "ns1",
       "dfs.ha.namenodes.ns1": "nn1,nn2",
       "dfs.namenode.rpc-address.ns1.nn1": "host-1:8020",
       "dfs.namenode.rpc-address.ns1.nn2": "host-2:8020",
       "fs.viewfs.mounttable.cluster.link./prod": "hdfs://ns1/prod",
   })
   ```

3. **Namespaced overrides** — use `hdfs.config.<key>` to forward any
   other Hadoop key not covered by the prefix whitelist.

The three sources can be combined; catalog options take precedence over
xml.

## Kerberos

A secured cluster still needs the GSSAPI system library
(`libgssapi-krb5-2` on Debian/Ubuntu, `krb5` via Homebrew on macOS,
`krb5-libs` on RHEL) plus a `krb5.conf`. Provide credentials by either:

- Running `kinit` yourself and pointing `KRB5CCNAME` at the cache, or
- Setting `security.kerberos.login.principal` and
  `security.kerberos.login.keytab` in catalog options — `pypaimon` will
  run `kinit` for you.

## Fallback behaviour

If the native backend fails to initialise (e.g. wheel missing on an
unsupported platform such as Windows), `pypaimon` automatically falls
back to the `pyarrow` (`libhdfs`/JVM) path and logs a warning. Disable
the fallback with `hdfs.client.fallback-to-pyarrow=false` if you want
hard failures instead.


# Native local vector search

For filesystem and REST tables, `native.enabled=true` also delegates local vector search
execution to Rust. Single-vector searches support Data Evolution and configured
PK vector indexes; batch searches use the existing Data Evolution result API.

```python
result = (table.new_vector_search_builder()
          .with_vector_column('embedding')
          .with_query_vector([1.0, 0.0])
          .with_limit(10)
          .execute_local())
```

Rust plans one snapshot, applies scalar and partition filters before Top-K,
searches indexes, scans uncovered rows and performs refinement. The returned
Python result can be passed to `with_global_index_result` as usual, including
scored physical-position splits for PK tables. Distributed Ray searches keep the
selected backend for planning and reading.


# Native local full-text search

For filesystem and REST Data Evolution tables with row tracking and Parquet files,
`native.enabled=true` delegates local full-text search to Rust core.
The Python builder and scored result API stay the same:

```python
import json

predicate = table.new_read_builder().new_predicate_builder().equal('category', 'news')
result = (table.new_full_text_search_builder()
          .with_query('content', json.dumps({'match': {'query': 'paimon'}}))
          .with_filter(predicate)
          .with_limit(10)
          .execute_local())
```

Primary-key full-text indexes accept partition filters only, as in Java.
Both local and staged searches reject a filter on a non-partition field.

Rust selects one snapshot, prunes partitions, evaluates scalar filters before
ranking, and searches indexed and uncovered rows. Full-text and scalar
`fast`, `full`, and `detail` search modes follow Java coverage semantics.
Scalar candidate refinement obeys `global-index.filter.refine-from-data`.
Search predicates `contains`, `endsWith`, and residual `LIKE` require
refinement for both BTree and bitmap indexes, as in Java. Simple `LIKE`
patterns are first rewritten to equality, prefix, suffix or substring
predicates; equality and prefix retain the underlying index's exactness.
Filtering keeps the complete shard or raw corpus for BM25 scoring.

A full-text index definition must exist even in `full` or `detail` mode.
Native search errors propagate to the caller. Use `native.enabled=false`
when opening the catalog or table for Python-only search features.


# Vector index range reads

Native vector indexes (`ivf-flat`, `ivf-pq`, `ivf-sq`, `ivf-rq`, and `diskann`)
read multiple file ranges concurrently when the input stream supports
thread-safe positional reads. Set the table option `vindex.read.parallelism`
to a positive integer to control the maximum number of concurrent reads per
index reader, including reads from concurrent native query callbacks.

The default is **4** for remote index paths and **1** for local paths (including
`file://`). Setting it to **1** disables range-level concurrency. Streams that
only support `seek` and `read` remain serialized. Workers are created lazily
and released when the index reader closes; separate readers have separate
budgets. This option controls index I/O, not shard search or native compute
threads.


# Native local index builds

With `native.enabled=true`, eligible filesystem and REST Data Evolution tables delegate
local full-text and vector index construction to Rust. Set
`global-index.build.parallelism` in table options or per-build options to bound
the number of shards built concurrently; the default is 1. Each shard owns its
writer and may also use native worker threads, so increase the value
conservatively. Commit messages retain shard plan order.

`GlobalIndexBuilder.build()` returns unpublished messages for either committer.
A failed build waits for started shards and cleans its private outputs.
After messages are returned, the caller owns those files. A failed or uncertain
commit retains them; use explicit abort only when they will not be committed.

# Native vector index training

The native vector index writer submits training vectors in bounded batches.
`<index-type>.train.sample-ratio` (or its field-level override) still selects
the same evenly spaced non-null vectors in the same order. Native training
receives the final corpus size for automatic IVF sizing. This bounds Python
training buffers; native training and index construction have their own
memory requirements.


# Vector fallback scoring and refinement

Raw vector fallback and refinement score regular FLOAT vectors in bounded
blocks using NumPy. List, large-list and fixed-size-list Arrow arrays are
supported, including slices and multiple chunks. Null or unsupported blocks
use the scalar path. Candidate filters are applied before scoring.

L2 and cosine retain scalar accumulation order. Inner product retains Python
`sum` semantics, including its behavior on newer Python versions. Existing
Top-K tie-breaking rules are preserved. The same scoring path is used for raw and
refined primary-key vector results.
