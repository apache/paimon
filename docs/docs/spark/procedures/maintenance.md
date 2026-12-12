---
title: "Compaction and Cleanup"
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

# Compaction and Cleanup

Compact data and manifests, expire unused history, or repair file metadata.
See [Dedicated Compaction](../../maintenance/dedicated-compaction) and
[Manage Snapshots](../../maintenance/manage-snapshots) for operational context.

For catalog selection and invocation syntax, see [Procedures](../procedures).

## compact

Compact files.

**Arguments**

- `table` (`STRING`, required): the target table identifier.
- `partitions` (`STRING`, optional): partition filter. a comma (",") represents AND; a semicolon (";") represents OR. If you want to compact one partition with date=01 and day=01, you need to write 'date=01,day=01'. Omit for all partitions. (Can't be used together with "where")
- `where` (`STRING`, optional): partition predicate. Omit for all partitions. (Can't be used together with "partitions")
- `order_strategy` (`STRING`, optional): 'order' or 'zorder' or 'hilbert' or 'none'. Omit for 'none'.
- `order_by` (`STRING`, optional): the columns to sort. Omit if 'order_strategy' is 'none'.
- `options` (`STRING`, optional): additional dynamic options of the table. These override stored table properties and are overridden by explicit procedure arguments.
- `partition_idle_time` (`STRING`, optional): this is used to do a full compaction for partition which had not received any new data for 'partition_idle_time'. And only these partitions will be compacted. This argument can not be used with order compact.
- `compact_strategy` (`STRING`, optional): `full` selects all candidate files in the chosen scope; `minor` selects files according to the compaction policy. Defaults to `minor` when incremental clustering is enabled, otherwise `full`.
- `buckets` (`STRING`, optional): fixed-bucket IDs, comma-separated IDs, or inclusive ranges, for example `'0-3,7'`. Omit to include all buckets. Valid only for fixed-bucket tables without sort compaction.
- `options_map` (`MAP<STRING, STRING>`, optional): additional dynamic table options, including values containing commas. Options are applied in the order `options`, then `options_map`, so map entries override matching keys in `options`. Both apply only to this invocation and do not modify stored table properties. This argument is appended after `buckets` for positional calls.

For ordinary bucket-unaware append tables without sorting or incremental clustering,
`compaction.file-num-limit` caps the number of candidate files scanned per batch at 100,000 by
default. Candidates can accumulate across scan batches, so a commit can compact more input files
than this limit. `compaction.multi-batch.enabled` defaults to `false`, so a call scans one batch.
Set it to `true` to continue scanning the starting snapshot through all batches. Each batch that
produces compaction tasks is committed separately.

Multi-batch compaction is supported only for tables with filesystem-managed snapshots. For a
version-managed catalog, a multi-batch call logs a warning and falls back to single-batch
compaction, which keeps the same behavior as before this option existed.

Appends committed after the starting snapshot are left for a later call. If another operation
replaces a candidate file, or changes its deletion vector after a task reads it, commit conflict
detection rejects the stale result. Rerun the call to plan from the latest snapshot.

Multi-batch compaction defers its automatic snapshot, partition, consumer, and tag time expiration
until scanning and rewriting end. The call runs deferred expiration after at least one batch
publishes a snapshot, unless a batch's commit or subsequent snapshot confirmation fails: the
snapshot can be durable while a post-commit callback (for example external catalog publication)
fails, and the publisher can fail after the snapshot file is already written, so neither finding
our snapshot in the history nor failing to find it proves the publication completed. In that case
expiration is skipped entirely and files referenced by the last published version are retained.
Snapshot expiration uses the latest snapshot and the table's retention settings. If a batch or
final cleanup fails, the call reports the error and keeps previously committed batches. Automatic
tag creation runs after each commit. Other writers or separate expiration jobs may still clean up
input files or manifests and cause the call to fail.

```sql
SET spark.sql.shuffle.partitions=10; --set the compact parallelism

CALL sys.compact(table => 'T', partitions => 'p=0;p=1',  order_strategy => 'zorder', order_by => 'a,b');

CALL sys.compact(table => 'T', where => 'p>0 and p<3', order_strategy => 'zorder', order_by => 'a,b');

CALL sys.compact(
  table => 'T',
  where => 'dt>10 and h<20',
  order_strategy => 'zorder',
  order_by => 'a,b',
  options => 'target-file-size=128m'
);

CALL sys.compact(table => 'T', partition_idle_time => '60s');

CALL sys.compact(table => 'T', compact_strategy => 'minor');

-- Process multiple batches for an ordinary bucket-unaware append table.
CALL sys.compact(
  table => 'T',
  options => 'compaction.multi-batch.enabled=true,compaction.file-num-limit=10000'
);

-- Limit full compaction to these buckets of a fixed-bucket table with at least 8 buckets.
CALL sys.compact(table => 'T', compact_strategy => 'full', buckets => '0-3,7');

-- Pass comma-containing values without splitting them into separate options.
CALL sys.compact(
  table => 'T',
  options => 'file.format.per.level=0:orc',
  options_map => map(
    'file.format.per.level', '0:avro,1:parquet'
  )
);
```

## plan_compaction

Preview one call to `sys.compact` for an ordinary bucket-unaware append table in Spark.
The procedure reads table metadata and, when needed, deletion vector (DV) indexes. It returns
one row per partition with candidate tasks and makes no changes to the table.

**Arguments**

| Argument | Type | Description |
| --- | --- | --- |
| `table` | `STRING` | Required. The target table identifier. |
| `partitions` | `STRING` | Optional. Partition specifications in the same format as `sys.compact`, using commas for AND and semicolons for OR. Mutually exclusive with `where`. |
| `where` | `STRING` | Optional. A SQL predicate over partition columns, with the same validation as `sys.compact`. Mutually exclusive with `partitions`. |
| `partition_idle_time` | `STRING` | Optional. Include only partitions that have received no new data for this duration, for example `'60s'`. Uses the same filter as `sys.compact`. |
| `options_map` | `MAP<STRING, STRING>` | Optional. Table option overrides for this call, such as `target-file-size`. |

**Result**

| Field | Type | Description |
| --- | --- | --- |
| `snapshot_id` | `BIGINT` | The snapshot used to plan the tasks. |
| `partition` | `STRING` | The partition in the same format as the `$files` system table. |
| `task_count` | `BIGINT` | Number of candidate compaction tasks. |
| `input_file_count` | `BIGINT` | Number of candidate data files across those tasks. |
| `input_bytes` | `BIGINT` | Total size in bytes of the candidate data files. |
| `estimated_output_file_count` | `BIGINT` | Estimated number of data files written by the tasks. |
| `estimated_output_bytes` | `BIGINT` | Estimated total size in bytes of the rewritten data files. |
| `partition_spec` | `MAP<STRING, STRING>` | Partition column names and values. Null partition values are SQL `NULL`. An unpartitioned table returns an empty map. |

```sql
CALL sys.plan_compaction(
  table => 'default.events',
  partitions => 'dt=2026-12-20;dt=2026-12-21',
  options_map => map('target-file-size', '128 MB')
);
```

| snapshot_id | partition | task_count | input_file_count | input_bytes | estimated_output_file_count | estimated_output_bytes | partition_spec |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 42 | `{2026-12-20}` | 1 | 20 | 100000000 | 1 | 90000000 | `{dt -> 2026-12-20}` |
| 42 | `{2026-12-21}` | 1 | 5 | 120000000 | 1 | 120000000 | `{dt -> 2026-12-21}` |

Use `input_bytes` to compare the amount of data each partition would rewrite. Subtract
`estimated_output_file_count` from `input_file_count` to compare the expected file count reduction.
In the example, the first partition has fewer input bytes and an estimated reduction of 19 files,
compared to 4 files in the second partition.

Use `partition_spec` to identify a partition when display strings coincide. Binary values are
hexadecimal, and timestamps with local time zone are ISO 8601 instants in UTC. When a partition
value contains a comma or semicolon, use a `where` predicate with a SQL literal to select that
partition in `sys.compact`. Use `IS NULL` for a null partition value.

### Limitations

- **Supported tables.** The first version supports Spark SQL and ordinary append tables with
  `bucket=-1`, no primary key, and both Data Evolution and incremental clustering disabled.
  The procedure returns an unsupported error for other table types and for tables with
  `query-auth.enabled=true`, since it reports raw partition values and file statistics.
- **Branch selection.** Use the same branch-qualified table name in both calls, for example
  ``table => 'default.`events$branch_dev`'``. The branch determines the schema, table options,
  and query authorization settings used for planning. `sys.plan_compaction` rejects `branch`
  in `options_map`. Branch names follow the Spark catalog's resolution rules. A REST catalog
  may fail to resolve `events$branch_main`. To preview `main`, use the base table name
  (`default.events`) in a session with no other branch selected.
- **One batch.** `compaction.file-num-limit` limits the candidate coverage of each call. Zero rows
  means the planner selected no tasks for this call or the table has no snapshot.
- **Snapshot freshness.** The result describes the returned `snapshot_id`. When `sys.compact`
  runs, it plans again. Writes or compaction between the calls can change the candidates.
  The preview checks `partition_idle_time` at the planning snapshot. Execution checks it after
  planning, so a new write during planning can cause `sys.compact` to skip a partition.
- **Estimated output file count.** For each task with surviving rows, the procedure divides
  its estimated output bytes by the effective `target-file-size` and rounds up to at least one
  file. Tasks with no surviving rows contribute zero. The result sums those estimates per
  partition. Actual file counts can vary with file rolling and compression.
- **Estimated output bytes.** For each input file, the estimate is its size multiplied by the
  fraction of rows that survive, using deletion counts from the planning snapshot. Files with no
  surviving rows or zero rows contribute zero. The procedure rounds the partition total to a
  whole byte. The model assumes that deleted and surviving rows have similar average byte sizes.
  If no rows were deleted, a nonempty file contributes its full input size. This column measures
  the estimated size of the rewritten data files. Actual storage reclamation depends on when
  the old files cease to be referenced by retained snapshots and are cleaned up.

## sort_data_evolution

Sort a Data Evolution append table within an inclusive range of input row IDs. Pass `range` as a
string of the form `'[start, end]'` with two nonnegative BIGINT bounds. The optional `where`
expression selects partitions. Every live file intersecting the selection must fit entirely
inside the range. An endpoint that
cuts a file causes the call to fail before writing. The result is the number of
rewritten partitions, including zero for an empty selection.
Query the [`$row_ranges` system table](../../concepts/system-tables#row-ranges-table)
to find complete ranges for a partition. The procedure requires `query-auth.enabled = false`
because it reads and rewrites the underlying physical files.

```sql
CALL sys.sort_data_evolution(
  table => 'default.samples',
  `range` => '[0,99999]',
  order_by => 'tenant_id,event_time',
  where => 'dt = 20261119'
);
```

Spark range-partitions the selected rows by table partition, the requested sort fields,
and the old row ID. A single table partition can use multiple reducers. Set
`spark.sql.shuffle.partitions` to control the number of shuffle partitions. A value of 1
sends all selected rows to one reducer. List comparable top-level fields in ascending priority order.
Nulls sort first, and the old row ID breaks ties.
The writer applies deletion vectors, writes the latest values of all columns, and
copies managed BLOB and dedicated vector data into new files in the same order.
Output files follow the table's normal rolling settings.

The shuffle carries managed BLOB descriptors. Each reducer copies the referenced data
when writing its sorted files. New row IDs are assigned in shuffle-range order.

Surviving rows in the selection receive new row IDs and the sort snapshot's ID as their
`_SEQUENCE_NUMBER`. Coordinate persisted row-ID
references, including BLOB views in downstream tables, before invoking the procedure.
The commit removes each global index file whose row-ID range overlaps a rewritten input
file group in the same partition. Disjoint index files remain usable. Rebuild missing index
coverage for the new row IDs and any unchanged rows covered by a removed index file.

## compact_database

Compact all tables across one or more databases.

**Arguments**

- `including_databases` (`STRING`, optional): regular expression to match databases to compact. Omit to match all databases (i.e. '.*').
- `including_tables` (`STRING`, optional): regular expression to match table identifiers (in 'db.table' form) to compact. Omit to match all tables (i.e. '.*').
- `excluding_tables` (`STRING`, optional): regular expression to match table identifiers to exclude from compaction.
- `options` (`STRING`, optional): additional dynamic options of the table. These override stored table properties and are overridden by explicit procedure arguments.

```sql
-- compact all databases
CALL sys.compact_database();

-- compact some databases (accept regular expression)
CALL sys.compact_database(including_databases => 'db1|db2');

-- compact some tables (accept regular expression)
CALL sys.compact_database(including_databases => 'db1', including_tables => 'db1.table1|db1.table2');

-- exclude some tables (accept regular expression)
CALL sys.compact_database(
  including_databases => 'db1',
  including_tables => '.*',
  excluding_tables => '.*ignore_table'
);

-- set table options
CALL sys.compact_database(including_databases => 'db1', options => 'target-file-size=128m');
```

## compact_chain_table

Compact chain table by merging snapshot and delta branches into the snapshot branch.

**Arguments**

- `table` (`STRING`, required): The target chain table identifier.
- `partition` (`STRING`, required): Partition specification format (e.g., 'dt="20250810",hour="22"').
- `overwrite` (`BOOLEAN`, optional): Whether to overwrite if the partition already exists in the snapshot branch. Default is false.

```sql
CALL sys.compact_chain_table(table => 'default.T', partition => 'dt="20250810",hour="22"');
```

## compact_manifest

Compact manifest files.

**Arguments**

- `table` (`STRING`, required): the target table identifier.
- `options` (`STRING`, optional): the additional dynamic options of the table. These override stored table properties and are overridden by explicit procedure arguments.
- `distributed` (`BOOLEAN`, optional): defaults to false. Set to true to read and merge manifests on Spark executors with a spillable shuffle. Set `parallelism` in `options` to a positive integer to control shuffle tasks (default: Spark default parallelism). Partitioned tables shuffle by partition to keep each partition together. Non-partitioned tables shuffle by bucket, allowing multiple buckets to use multiple merge tasks. A single-bucket non-partitioned table still uses one merge task. Within each partition and bucket, the merge preserves the relative order of surviving ADD entries. Each task holds the DELETE identifiers for one bucket at a time in memory. Distributed compaction does not support manifest sort or postpone-bucket tables (`bucket=-2`), whose read precedence depends on manifest scan order. If there are no DELETE entries, Spark skips compaction when there is only one manifest or every manifest is at least `manifest.target-file-size` in size.
- `dry_run` (`BOOLEAN`, optional): when true, logs manifest metadata statistics without actually compacting. When manifest sort is enabled, the log also contains the number of manifest files in each level built by manifest sort. The result is printed to the application log; the SQL return value is still `true`.
- `manifest_sort_enabled` (`BOOLEAN`, optional): whether to use manifest sort rewrite for this invocation.
- `manifest_sort_partition_field` (`STRING`, optional): partition field used to sort manifest entries. Defaults to the first partition field.
- `manifest_sort_max_rewrite_size` (`STRING`, optional): maximum manifest size rewritten by one sort pass.
When manifest sort is enabled, `compact_manifest` performs a full sort using the layout selected
from the table options. The existing `manifest_sort_max_rewrite_size` limit still controls the
amount of manifest data rewritten in one invocation.

```sql
CALL sys.compact_manifest(`table` => 'default.T');

CALL sys.compact_manifest(
  `table` => 'default.T', distributed => true, options => 'parallelism=16');

CALL sys.compact_manifest(`table` => 'default.T', dry_run => true);

CALL sys.compact_manifest(
  `table` => 'default.T',
  manifest_sort_enabled => true,
  manifest_sort_partition_field => 'dt',
  manifest_sort_max_rewrite_size => '1 gb'
);
```

## materialize_deletion_vectors

Applies deletion vectors to the latest state of an unaware-bucket Data Evolution table and assigns
new row IDs to surviving rows. Affected global indexes are dropped. Spark processes bounded batches
until all matching deletion vectors are materialized. Historical snapshots and tags can retain the
replaced files until snapshot expiration.

**Arguments**

- `table` (`STRING`, required): the target table identifier.
- `partitions` (`STRING`, optional): partition filter. Cannot be used together with where.
- `options` (`STRING`, optional): additional dynamic table options.
- `where` (`STRING`, optional): partition predicate. Cannot be used together with partitions.

```sql
CALL sys.materialize_deletion_vectors(table => 'T');

CALL sys.materialize_deletion_vectors(table => 'T', partitions => 'dt=2026-08-12');
```

## rescale

Rescale partitions of a table by changing the bucket number.

**Arguments**

- `table` (`STRING`, required): the target table identifier.
- `bucket_num` (`INT`, optional): resulting bucket number after rescale. The default value is the current bucket number of the table. Cannot be empty for postpone bucket tables.
- `partitions` (`STRING`, optional): partition filter. Omit for all partitions. (Can't be used together with "where")
- `where` (`STRING`, optional): partition predicate. Omit for all partitions. (Can't be used together with "partitions")

```sql
CALL sys.rescale(
  table => 'default.T',
  bucket_num => 16,
  partitions => 'dt=20250217,hh=08;dt=20250217,hh=09'
);
```

## expire_snapshots

Expire snapshots.

**Arguments**

- `table` (`STRING`, required): the target table identifier.
- `retain_max` (`INT`, optional): the maximum number of completed snapshots to retain.
- `retain_min` (`INT`, optional): the minimum number of completed snapshots to retain.
- `older_than` (`STRING`, optional): timestamp before which snapshots will be removed.
- `max_deletes` (`INT`, optional): the maximum number of snapshots that can be deleted at once.
- `options` (`STRING`, optional): the additional dynamic options of the table. These override stored table properties and are overridden by explicit procedure arguments.

```sql
CALL sys.expire_snapshots(table => 'default.T', retain_max => 10, options => 'snapshot.expire.limit=1');
```

## expire_changelogs

Expire separated changelog files. Unspecified arguments fall back to table properties
(`changelog.num-retained.max` / `changelog.num-retained.min` / `changelog.time-retained`, or the
corresponding `snapshot.*` options when changelog options are not set, and `snapshot.expire.limit`
for `max_deletes`). `retain_min` and `retain_max` are applied against the latest snapshot id, not
the long-lived changelog count. The procedure returns `deleted_changelogs_count`, the number of
changelogs successfully deleted. A missing changelog, one skipped after a file-skipper failure, or
one whose changelog file is still present after a failed deletion, is not included.

**Arguments**

- `table` (`STRING`, required): the target table identifier.
- `retain_max` (`INT`, optional): the maximum number of completed changelogs to retain.
- `retain_min` (`INT`, optional): the minimum number of completed changelogs to retain.
- `older_than` (`STRING`, optional): timestamp before which changelogs will be removed.
- `max_deletes` (`INT`, optional): the maximum number of changelogs that can be deleted at once.
- `delete_all` (`BOOLEAN`, optional): when true, delete all separated changelogs. Cannot be combined with `retain_max`, `retain_min`, `older_than`, `max_deletes` or `options`.
- `options` (`STRING`, optional): the additional dynamic options of the table. These override stored table properties and are overridden by explicit procedure arguments.

```sql
CALL sys.expire_changelogs(table => 'default.T', retain_max => 8);

CALL sys.expire_changelogs(table => 'default.T', older_than => '2024-01-01 12:00:00', max_deletes => 2);

CALL sys.expire_changelogs(table => 'default.T', options => 'changelog.num-retained.max=8, changelog.num-retained.min=4');

CALL sys.expire_changelogs(table => 'default.T', delete_all => true);
```

## expire_partitions

Expire partitions.

**Arguments**

- `table` (`STRING`, required): the target table identifier.
- `expiration_time` (`STRING`, optional): the expiration interval of a partition. A partition will be expired if it's lifetime is over this value. Partition time is extracted from the partition value.
- `timestamp_formatter` (`STRING`, optional): the formatter to format timestamp from string.
- `timestamp_pattern` (`STRING`, optional): the pattern to get a timestamp from partitions.
- `expire_strategy` (`STRING`, optional): specifies the expiration strategy for partition expiration, possible values: 'values-time' or 'update-time' , 'values-time' as default.
- `max_expires` (`INT`, optional): The maximum of limited expired partitions, it is optional.
- `options` (`STRING`, optional): the additional dynamic options of the table. These override stored table properties and are overridden by explicit procedure arguments.

```sql
CALL sys.expire_partitions(
  table => 'default.T',
  expiration_time => '1 d',
  timestamp_formatter => 'yyyy-MM-dd',
  timestamp_pattern => '$dt',
  expire_strategy => 'values-time',
  options => 'partition.expiration-max-num=2'
);
```

## remove_orphan_files

Remove the orphan data files and metadata files.

**Arguments**

- `table` (`STRING`, required): the target table identifier. Use `database_name.*` to process the whole database.
- `older_than` (`STRING`, optional): to avoid deleting newly written files, this procedure only deletes orphan files older than 1 day by default. This argument can modify the interval.
- `dry_run` (`BOOLEAN`, optional): when true, view only orphan files, don't actually remove files. Default is false.
- `parallelism` (`INT`, optional): The maximum number of concurrent deleting files. By default is the number of processors available to the Java virtual machine.
- `mode` (`STRING`, optional): The mode of remove orphan clean procedure (local or distributed) . By default is distributed.
- `where` (`STRING`, optional): a deterministic predicate on partition columns of a single partitioned table. Supports both `local` and `distributed` modes. Cannot be combined with `database_name.*`.

When `where` is set, only matching physical partition directories are searched for orphan data
files, including expired partitions no longer present in snapshots. Equality predicates can
address partition directories directly; range predicates enumerate partition directories and
prune nonmatching subtrees before listing bucket contents. References from all retained snapshots,
tags, changelogs and branches are still checked across the table. Table-wide orphan metadata
files are not removed by a partition-filtered invocation. Omitting `where` keeps the existing
table-wide cleanup behavior.

Unparseable partition directories are skipped. Blank string literals in `where` are rejected
because null, empty and whitespace-only values share the default partition directory. Use
`IS NULL` to select that shared physical partition. In local mode, matching empty partition
directories are also eligible for cleanup, subject to `older_than` and `dry_run`.

Spark exposes timestamp values at microsecond precision. To avoid selecting physical partitions
outside the requested Spark predicate, `where` value predicates referring to timestamp partition
columns with precision greater than 6 are rejected, including comparisons and `IN` predicates
inside `AND`, `OR` or `NOT`. Direct `IS NULL` / `IS NOT NULL` checks on those columns and
predicates on other partition columns remain supported. Calls without `where` are unaffected.

This procedure does not delete primary-key `.managed.blob` packs. Use [`remove_orphan_blobs`](#remove_orphan_blobs).

```sql
CALL sys.remove_orphan_files(table => 'default.T', older_than => '2023-10-31 12:00:00');

CALL sys.remove_orphan_files(table => 'default.*', older_than => '2023-10-31 12:00:00');

CALL sys.remove_orphan_files(table => 'default.T', older_than => '2023-10-31 12:00:00', dry_run => true);

CALL sys.remove_orphan_files(
  table => 'default.T',
  where => 'year = 2026 AND month <= 10',
  dry_run => true
);

CALL sys.remove_orphan_files(
  table => 'default.T',
  older_than => '2023-10-31 12:00:00',
  dry_run => true,
  parallelism => 5
);

CALL sys.remove_orphan_files(
  table => 'default.T',
  older_than => '2023-10-31 12:00:00',
  dry_run => true,
  parallelism => 5,
  mode => 'local'
);
```

## remove_orphan_blobs

Remove unreferenced primary-key `.managed.blob` packs.

**Arguments**

- `table` (`STRING`, required): the target table identifier. Use `database_name.*` to process the whole database.
- `older_than` (`STRING`, optional): an absolute timestamp cutoff. Only packs whose modification time is earlier than this timestamp are candidates. The default cutoff is 1 day before the procedure starts.
- `dry_run` (`BOOLEAN`, optional): when true, calculate the candidate file count and total bytes without deleting files. The procedure returns aggregate counts, not individual pack paths. Default is false.
- `parallelism` (`INT`, optional): per-table concurrency. In `distributed` mode this is the Spark task parallelism of each table job (default: the larger of Spark's default parallelism and `spark.sql.shuffle.partitions`). In `local` mode this is the per-table file-operation thread limit (default: the number of processors available to the Java virtual machine). For `database_name.*`, `distributed` mode runs tables one Spark job at a time, so cluster concurrency stays within this per-table value; `local` mode may run several tables at once, so total threads can exceed this value.
- `mode` (`STRING`, optional): The mode of remove orphan blob procedure (`local` or `distributed`). By default is `distributed`.

```sql
CALL sys.remove_orphan_blobs(table => 'default.T', older_than => '2023-10-31 12:00:00');

CALL sys.remove_orphan_blobs(table => 'default.*', older_than => '2023-10-31 12:00:00');

CALL sys.remove_orphan_blobs(table => 'default.T', older_than => '2023-10-31 12:00:00', dry_run => true);

CALL sys.remove_orphan_blobs(
  table => 'default.T',
  older_than => '2023-10-31 12:00:00',
  dry_run => false,
  parallelism => 5
);

CALL sys.remove_orphan_blobs(
  table => 'default.T',
  older_than => '2023-10-31 12:00:00',
  dry_run => false,
  parallelism => 5,
  mode => 'local'
);
```

## remove_unexisting_files

Procedure to remove unexisting data files from manifest entries. See [Java docs](https://github.com/apache/paimon/blob/master/paimon-flink/paimon-flink-common/src/main/java/org/apache/paimon/flink/action/RemoveUnexistingFilesAction.java) for
detailed use cases. Note that user is on his own risk using this procedure, which may cause data
loss when used outside from the use cases listed in Java docs.

**Arguments**

- `table` (`STRING`, required): the target table identifier. Use `database_name.*` to process the whole database.
- `dry_run` (`BOOLEAN`, optional): only check what files will be removed, but not really remove them. Default is false.
- `parallelism` (`INT`, optional): number of parallelisms to check files in the manifests.

```sql
-- remove unexisting data files in the table `mydb.myt`
CALL sys.remove_unexisting_files(table => 'mydb.myt');

-- only check what files will be removed, but not really remove them (dry run)
CALL sys.remove_unexisting_files(table => 'mydb.myt', dry_run => true);
```

## remove_unexisting_manifests

Remove missing manifest files from the latest snapshot's manifest list and commit a replacement snapshot.

This procedure may cause data loss when used outside of the documented repair cases.

**Arguments**

- `table` (`STRING`, required): the target table identifier. To repair a branch, backtick-quote the table name so `$` stays inside the identifier.

```sql
CALL sys.remove_unexisting_manifests(table => 'mydb.myt');

CALL sys.remove_unexisting_manifests(table => 'mydb.`myt$branch_rt`');
```

## purge_files

Clear table with purge files.

**Arguments**

- `table` (`STRING`, required): the target table identifier.

```sql
CALL sys.purge_files(table => 'default.T');
```

## repair

Synchronize information from the file system to Metastore.

**Arguments**

- `database_or_table` (`STRING`, required): empty or the target database name or the target table identifier, if you specify multiple tags, delimiter is ','

```sql
CALL sys.repair('test_db.T');

CALL sys.repair('test_db.T,test_db01,test_db.T2');
```

## repair_earliest_snapshot

Repair the earliest snapshot hint for a table.

**Arguments**

- `table` (`STRING`, required): the target table identifier.
- `snapshot_id` (`BIGINT`, required): the snapshot ID to set as the earliest snapshot.

```sql
CALL sys.repair_earliest_snapshot(table => 'test_db.T', snapshot_id => 10);
```
