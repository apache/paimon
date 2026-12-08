---
title: "Compaction and Layout"
sidebar_position: 1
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

# Compaction and Layout

Compact data files and manifests, rescale buckets, or maintain row IDs.

See [Procedures](../procedures) for Flink version requirements, argument conventions, and catalog selection.

## compact

To compact a table. Arguments:

- `table` (required): the target table identifier.

- `partitions` (optional): partition filter.

- `order_strategy` (optional): 'order' or 'zorder' or 'hilbert' or 'none'.

- `order_by` (optional): the columns need to be sort. Left empty if 'order_strategy' is 'none'.

- `options` (optional): additional dynamic options of the table. It prioritizes higher than original `tableProp` and lower than `procedureArg`.

- `where` (optional): partition predicate(Can't be used together with "partitions"). Note: as where is a keyword,a pair of backticks need to add around like `where`.

- `partition_idle_time` (optional): this is used to do a full compaction for partition which had not received any new data for 'partition_idle_time'. And only these partitions will be compacted. This argument can not be used with order compact.
  For Data Evolution tables, batch compaction selects partitions whose latest data file in the planning snapshot is at least this old.
  The filter applies together with `partitions` or `where`. File selection follows the table's Data Evolution compaction options.

- `compact_strategy` (optional): this determines how to pick files to be merged, the default is determined by the runtime execution mode. 'full' strategy only supports batch mode. All files will be selected for merging. 'minor' strategy: Pick the set of files that need to be merged based on specified conditions.

- `buckets` (optional): fixed-bucket IDs, comma-separated IDs, or inclusive ranges, for example `'0-3,7'`. Omit to include all buckets. Valid only for fixed-bucket tables without sort compaction.

**Syntax**

```sql
-- Use named argument
CALL [catalog.]sys.compact(
    `table` => 'table',
    partitions => 'partitions',
    order_strategy => 'order_strategy',
    order_by => 'order_by',
    options => 'options',
    `where` => 'where',
    partition_idle_time => 'partition_idle_time',
    compact_strategy => 'compact_strategy',
    buckets => 'buckets');

-- Use indexed argument
CALL [catalog.]sys.compact('table');

CALL [catalog.]sys.compact('table', 'partitions');

CALL [catalog.]sys.compact('table', 'order_strategy', 'order_by');

CALL [catalog.]sys.compact('table', 'partitions', 'order_strategy', 'order_by');

CALL [catalog.]sys.compact('table', 'partitions', 'order_strategy', 'order_by', 'options');

CALL [catalog.]sys.compact('table', 'partitions', 'order_strategy', 'order_by', 'options', 'where');

CALL [catalog.]sys.compact(
    'table',
    'partitions',
    'order_strategy',
    'order_by',
    'options',
    'where',
    'partition_idle_time'
);

CALL [catalog.]sys.compact(
    'table',
    'partitions',
    'order_strategy',
    'order_by',
    'options',
    'where',
    'partition_idle_time',
    'compact_strategy'
);
```

**Example**

```sql
-- use partition filter
CALL sys.compact(
    `table` => 'default.T',
    partitions => 'p=0',
    order_strategy => 'zorder',
    order_by => 'a,b',
    options => 'sink.parallelism=4'
);

-- use partition predicate
CALL sys.compact(
    `table` => 'default.T',
    `where` => 'dt>10 and h<20',
    order_strategy => 'zorder',
    order_by => 'a,b',
    options => 'sink.parallelism=4'
);
```

## compact_database

To compact databases. Arguments:

- `includingDatabases`: to specify databases. You can use regular expression.

- `mode`: compact mode. "divided" (default): start a sink for each table, detecting the new table requires restarting the job; "combined": start a single combined sink for all tables, the new table will be automatically detected. If no table matches, a batch job fails, while a streaming job logs a warning and keeps waiting for matching tables.

- `includingTables`: to specify tables. The format is `databaseName.tableName`, and the whole name must match. You can use regular expression, for example `.*\.table_.*`.

- `excludingTables`: to specify tables that are not compacted. The usage is same as `includingTables`.

- `tableOptions`: additional dynamic options of the table.

- `partition_idle_time`: this is used to do a full compaction for partition which had not received any new data for 'partition_idle_time'. And only these partitions will be compacted.
  For Data Evolution tables, batch compaction selects partitions whose latest data file in the planning snapshot is at least this old.

- `compact_strategy` (optional): this determines how to pick files to be merged, the default is determined by the runtime execution mode. 'full' strategy only supports batch mode. All files will be selected for merging. 'minor' strategy: Pick the set of files that need to be merged based on specified conditions.

**Syntax**

```sql
-- Use named argument
CALL [catalog.]sys.compact_database(
    including_databases => 'includingDatabases',
    mode => 'mode',
    including_tables => 'includingTables',
    excluding_tables => 'excludingTables',
    table_options => 'tableOptions',
    partition_idle_time => 'partitionIdleTime',
    compact_strategy => 'compact_strategy');

-- Use indexed argument
CALL [catalog.]sys.compact_database();

CALL [catalog.]sys.compact_database('includingDatabases');

CALL [catalog.]sys.compact_database('includingDatabases', 'mode');

CALL [catalog.]sys.compact_database('includingDatabases', 'mode', 'includingTables');

CALL [catalog.]sys.compact_database('includingDatabases', 'mode', 'includingTables', 'excludingTables');

CALL [catalog.]sys.compact_database(
    'includingDatabases',
    'mode',
    'includingTables',
    'excludingTables',
    'tableOptions'
);

CALL [catalog.]sys.compact_database(
    'includingDatabases',
    'mode',
    'includingTables',
    'excludingTables',
    'tableOptions',
    'partitionIdleTime'
);

CALL [catalog.]sys.compact_database(
    'includingDatabases',
    'mode',
    'includingTables',
    'excludingTables',
    'tableOptions',
    'partitionIdleTime',
    'compact_strategy'
);
```

**Example**

```sql
CALL sys.compact_database(
    including_databases => 'db1|db2',
    mode => 'combined',
    including_tables => '.*\.table_.*',
    excluding_tables => '.*\.ignore',
    table_options => 'sink.parallelism=4',
    compact_strategy => 'full');
```

## compact_chain_table

To compact chain table by merging snapshot and delta branches into the snapshot branch. Arguments:

- `table`: the target chain table identifier. Cannot be empty.

- `partition`: partition specification format (e.g., 'dt=20250810,hour=22'). Cannot be empty.

- `overwrite`: whether to overwrite if the partition already exists in the snapshot branch. Default is false. Optional.

**Syntax**

```sql
-- Use named argument
CALL [catalog.]sys.compact_chain_table(
    `table` => 'table',
    partition => 'partition',
    overwrite => overwrite);

-- Use indexed argument
CALL [catalog.]sys.compact_chain_table('table', 'partition');

CALL [catalog.]sys.compact_chain_table('table', 'partition', overwrite);
```

**Example**

```sql
CALL sys.compact_chain_table(`table` => 'default.T', partition => 'dt=20250810,hour=22');

CALL sys.compact_chain_table('default.T', 'dt=20250810,hour=22', true);
```

## compact_manifest

To compact_manifest the manifests. Arguments:

- `table`: the target table identifier. Cannot be empty.

- `options`: the additional dynamic options of the table. It prioritizes higher than original `tableProp` and lower than `procedureArg`.

- dry_run (Boolean, optional): when true, returns manifest metadata statistics without actually compacting. When manifest sort is enabled, the result also contains the number of manifest files in each level built by manifest sort.

- manifest_sort_enabled (Boolean, optional): whether to use manifest sort rewrite for this invocation.

- manifest_sort_partition_field (String, optional): partition field used to sort manifest entries. Defaults to the first partition field.

- manifest_sort_max_rewrite_size (String, optional): maximum manifest size rewritten by one sort pass.

When manifest sort is enabled, `compact_manifest` performs a full sort using the layout selected
from the table options. The existing `manifest_sort_max_rewrite_size` limit still controls the
amount of manifest data rewritten in one invocation.

**Syntax**

```sql
CALL [catalog.]sys.compact_manifest(`table` => 'identifier');

CALL [catalog.]sys.compact_manifest(`table` => 'identifier', 'options' => 'key1=value1,key2=value2');

CALL [catalog.]sys.compact_manifest(`table` => 'identifier', `dry_run` => true);

CALL [catalog.]sys.compact_manifest(
    `table` => 'identifier',
    `manifest_sort_enabled` => true,
    `manifest_sort_partition_field` => 'dt',
    `manifest_sort_max_rewrite_size` => '1 gb'
);
```

**Example**

```sql
CALL sys.compact_manifest(`table` => 'default.T');

CALL sys.compact_manifest(`table` => 'default.T', `dry_run` => true);

CALL sys.compact_manifest(
    `table` => 'default.T',
    `manifest_sort_enabled` => true,
    `manifest_sort_partition_field` => 'dt',
    `manifest_sort_max_rewrite_size` => '1 gb'
);
```

## drop_column_stats

Remove selected columns' value statistics from the latest snapshot of an ordinary append table
or a Data Evolution append table. Primary-key tables are not supported because their TTL compaction
can depend on column statistics.

Arguments:

- table (String): table identifier.
- columns (String): comma-separated top-level column names.
  Whitespace around unquoted names is ignored. Use backticks to preserve names containing spaces
  or commas, and double a backtick to escape it within a quoted name.
- options (String, optional): options for this call, for example `branch=dev`.

Before using this procedure, upgrade and restart all DIFF readers of the table to a Paimon version
that compares file identities independently of column statistics. Older readers can return existing
data as newly added rows after statistics are removed. Then set
`drop-column-stats.readers-upgraded=true` in the call's `options`. The default is `false`, which rejects
the operation before writing metadata. This option records the operator's confirmation; it does not
detect other jobs' versions. It must only be enabled after the reader rollout is complete.

Only affected manifests are rewritten. Manifest entries keep their order; manifests are not merged
or sorted. Data files, historical snapshots, keys, row-tracking metadata, and partition statistics
are unchanged. Future writes continue collecting statistics according to the table options.
Repeating the same removal does not create another snapshot when no matching statistics remain.

```sql
CALL sys.drop_column_stats(`table` => 'default.T', `columns` => 'payload,raw_text',
  `options` => 'drop-column-stats.readers-upgraded=true');
CALL sys.drop_column_stats(
  `table` => 'default.T', `columns` => 'payload', `options` => 'branch=dev,drop-column-stats.readers-upgraded=true');
```

## rescale

Rescale one partition of a table. Arguments:

- `table`: The target table identifier. Cannot be empty.

- `bucket_num`: Resulting bucket number after rescale. The default value of argument bucket_num is the current bucket number of the table. Cannot be empty for postpone bucket tables.

- `partition`: What partition to rescale. For partitioned table this argument cannot be empty.

- `scan_parallelism`: Parallelism of source operator. The default value is the current bucket number of the partition.

- `sink_parallelism`: Parallelism of sink operator. The default value is equal to bucket_num.

**Syntax**

```sql
CALL [catalog.]sys.rescale(
    `table` => 'identifier',
    `bucket_num` => bucket_num,
    `partition` => 'partition',
    `scan_parallelism` => scan_parallelism,
    `sink_parallelism` => sink_parallelism
);
```

**Example**

```sql
CALL sys.rescale(`table` => 'default.T', `bucket_num` => 16, `partition` => 'dt=20250217,hh=08');
```

## sort_data_evolution

Sort a Data Evolution append table in batch mode. Pass `range` as a string of the form
`'[start, end]'` with two inclusive, nonnegative BIGINT bounds.
The optional `where` expression selects partitions. Every live file that intersects
the selection must fit entirely inside the range. A partial file group fails the job
before writing.
Query the [`$row_ranges` system table](../../concepts/system-tables#row-ranges-table)
to find complete ranges for a partition. The procedure requires `query-auth.enabled = false`
because it reads and rewrites the underlying physical files.

```sql
SET 'execution.runtime-mode' = 'batch';
SET 'table.dml-sync' = 'true';

CALL sys.sort_data_evolution(
    `table` => 'default.samples',
    `range` => '[0,99999]',
    order_by => 'tenant_id,event_time',
    `where` => 'dt = 20261119');

-- Flink 1.18 positional calls
CALL sys.sort_data_evolution('default.samples', '[0,99999]', 'tenant_id,event_time');
CALL sys.sort_data_evolution('default.samples', '[0,99999]', 'tenant_id,event_time', 'dt = 20261119');
```

Each selected partition is sorted independently by the listed top-level fields
in ascending order, with nulls first and the old row ID as a tie-breaker.
The writer applies deletion vectors and rewrites all current column values together,
including managed BLOBs and dedicated vectors. Surviving rows receive new row IDs
and the sort snapshot's ID as their `_SEQUENCE_NUMBER`.
Update downstream references to the old row IDs. The commit removes each global index file
whose row-ID range overlaps a rewritten input file group in the same partition. Disjoint
index files remain usable. Rebuild missing index coverage for the new row IDs and any
unchanged rows covered by a removed index file. A selection with no matching rows or files
to process is successful. With `table.dml-sync` enabled the call waits and returns `Success`.
In asynchronous mode it returns the Flink job ID.

Flink range-partitions the selected rows by table partition, sort fields and old row ID.
Multiple subtasks can sort and write parts of one table partition. Set
`unaware-bucket.compaction.parallelism` to control the number of subtasks. The default
uses the execution environment's parallelism, or 1 if it is unspecified. At parallelism 1, one
subtask sorts and writes all selected partitions. Each subtask spills to TaskManager temporary
directories as needed. Managed BLOBs travel through the shuffle as descriptors.
New row IDs follow shuffle-range order.

## materialize_deletion_vectors

Applies deletion vectors to the latest state of an unaware-bucket Data Evolution table and assigns new row IDs to surviving rows. Affected global indexes are dropped. One invocation processes one bounded batch with a soft target of 100,000 deletion vectors; an overlapping row-ID component is not split and can exceed the target. Invoke the procedure repeatedly until an invocation makes no changes. Historical snapshots and tags can retain the replaced files until snapshot expiration. Arguments:

- `table` (required): the target table identifier.

- `partitions` (optional): partition filter.

- `options` (optional): additional dynamic table options.

- `where` (optional): partition predicate (cannot be used together with partitions).

**Syntax**

```sql
-- Use named argument
CALL [catalog.]sys.materialize_deletion_vectors(
    `table` => 'table',
    partitions => 'partitions',
    options => 'options',
    `where` => 'where');

-- Use indexed argument
CALL [catalog.]sys.materialize_deletion_vectors('table');

CALL [catalog.]sys.materialize_deletion_vectors('table', 'partitions', 'options', 'where');
```

**Example**

```sql
CALL sys.materialize_deletion_vectors(`table` => 'default.T');

CALL sys.materialize_deletion_vectors(`table` => 'default.T', partitions => 'dt=2026-08-12');
```

## reassign_row_id

Reassign row IDs for a data evolution table by rewriting metadata. Argument:

- `table`: `databaseName.tableName`.

- `partitions`: specific partitions.

**Syntax**

```sql
-- Use named argument
CALL [catalog.]sys.reassign_row_id(<`table` => identifier> [, <partitions => partitions>]);

-- Use indexed argument
CALL [catalog.]sys.reassign_row_id(<identifier> [, <partitions>]);
```

**Example**

```sql
-- reassign row IDs for the whole table
CALL sys.reassign_row_id(`table` => 'test_db.T');

-- reassign row IDs for the specified partition in the table
CALL sys.reassign_row_id(`table` => 'test_db.T', partitions => 'pt=a');
```
