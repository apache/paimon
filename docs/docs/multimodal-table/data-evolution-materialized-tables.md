---
title: "Incremental Materialized Tables"
---

<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements. See the NOTICE file
distributed with this work for additional information
regarding copyright ownership. The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"). You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Incremental Materialized Tables

A materialized table stores the results of a deterministic projection and optional filter over
one [Data Evolution](./data-evolution) source table. Each source row produces at most one target
row. For example, queries can read a typed `pose_200 ARRAY<FLOAT>` column and its query keys from
the target after a refresh extracts that array from the source `VARIANT` payload.

Use a separate Data Evolution target with `file.format=row`, `bucket=-1`, row tracking, and
deletion vectors. The target stores the source `_ROW_ID` in a `source_row_id BIGINT` column and
allocates its own internal `_ROW_ID`. This lets refresh update or delete source rows individually,
even when they have the same business key or projected values.

In Spark 4.1, create the target with `CREATE TABLE`, store the `SELECT` in
`materialized-table.definition-query`, and run `CALL sys.refresh_materialized_table`.
The same procedure handles initial materialization and subsequent refreshes. See the
[Spark SQL example](../spark/procedures/metadata#refresh_materialized_table).

## Plan Source Changes

A refresh pins the source data to a snapshot `H` and reads it with the current source schema.
Let `L` be the source snapshot recorded by the previous refresh. The planner reads data delta
manifests and deletion-vector index metadata for snapshots after `L` through `H`. It merges
overlapping or adjacent ranges of source row IDs, then reads the affected rows at `H`.

The planner uses each preceding snapshot's `nextRowId` to identify new allocations. A regular
data file's range comes from `firstRowId` and `rowCount`.

| Source change | Refresh behavior |
| --- | --- |
| Append with newly allocated row IDs | Include the new range. A row can match the filter through a default or NULL even if the file omits a referenced column. |
| Partial-column update | Include the file range when its written fields intersect the fields used by the projection or filter. |
| Overwrite, partition drop, truncate, or rollback as latest | Include the added and removed ranges. Restored rows can keep old IDs and can contribute even to constant projections. |
| Deletion-vector change | Compare adjacent snapshots. For a shared anchor file, translate changed positions to source row IDs. When anchors or ranges change, include the affected old and new ranges. |
| Ordinary Data Evolution compaction, manifest compaction, statistics, and index maintenance | Advance the checkpoint when row identity, visible values, and deletions are preserved. Read affected ranges for file rewrites that may change results. |
| Row-ID reassignment, range sort that assigns new IDs, or missing or incompatible source history | Rebuild the target from `H`. |

The planner binds dependencies by top-level schema field ID. It includes source fields used in the
`SELECT` and `WHERE`, including expressions that produce target partition values. It interprets
`writeCols` using the file's write schema, accounting for omitted metadata, renamed columns, and
nested writes. An update to any nested field of a referenced top-level column selects the file
range. A file range may cover more rows than the update changed. See the
[Data Evolution file layout](./data-evolution-file-layout) and the
[global index refresh planner](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/globalindex/DataEvolutionGlobalIndexRefreshPlanner.java).

`APPEND` commits can add rows or write new column files for existing rows. A deletion-vector-only
change can leave the data files identical across two snapshots. The planner reads the delta
manifests with `ManifestList.readDeltaManifests` and the index metadata with `IndexFileHandler`
so it can account for both file changes and changes to row visibility.

`reassign_row_id` can replace base manifests with an empty delta manifest. The planner checks
the snapshot marker from `SerializationAssignment.planFile` and rebuilds when new row-ID
allocations cannot be explained by ordinary appends. For the effects of other maintenance
operations on row IDs, see [Data Evolution Maintenance](./data-evolution-maintenance#compaction-and-row-id-lifetime).

## Compute Target Changes

Refresh uses `ReadBuilder.withReadType` and `withRowRanges` to read only the source row ID and
referenced columns at `H`. It matches the candidate IDs to `source_row_id` in the target to find
the previous projected values and the anchor file and position for any deletion. Newly allocated
source IDs can skip the target lookup. When there are many disjoint ranges, refresh groups some
ranges into wider predicates for file pruning and filters the returned rows by the exact ranges.

| Previous target row | Projected row at `H` | Target action |
| --- | --- | --- |
| Absent | Present | Write a full ROW record. |
| Present | Absent | Delete the old row with a deletion vector. |
| Present | Present with changed values | Delete the old row with a deletion vector and write a full ROW record. |
| Absent | Absent | Advance the checkpoint. |
| Present | Present with identical values | Advance the checkpoint. |

Refresh evaluates the final version of each affected source row once per run. This handles
multiple updates between refreshes and rows entering or leaving the filter. Writing complete ROW
records keeps the projected values and their query keys together.

An optional BTree index on `source_row_id` can accelerate target lookups. Refresh uses
`scalar-index.search-mode=full` to include ranges that the index has yet to cover. Readers using
`fast` mode can select a snapshot with confirmed index coverage. See
[index management](./global-index/manage-indexes) for coverage and refresh behavior.

## Publishing and Recovery

The target snapshot stores the source table and branch, source snapshot ID and UUID, and a
signature of the definition, schemas, and options in the
`materialized-table.refresh-checkpoint` property. Each refresh uses that checkpoint as `L`.
It verifies source snapshot identity against storage because a rollback can reuse a numeric
snapshot ID.

The target submits new ROW files and deletion-vector index changes as `DataIncrement` messages.
`BaseAppendDeleteFileMaintainer` prepares the deletion vectors, and
`CommitMessageImpl.withCheckFromSnapshot` sets their conflict-check baseline. The
`ManifestCommittable` publishes those changes with the checkpoint supplied through `addProperty`.

A checkpoint-only advance creates a metadata-only commit. Compaction and index maintenance carry
the checkpoint forward when they preserve visible rows. Repairing a target by dropping missing
manifests clears its checkpoint and triggers a rebuild on the next refresh.

Each refresh checks that the target snapshot and persisted schema still match the versions used
to plan the write. Retry a `ConcurrentModificationException` by running refresh again. A failure
before publication cleans up the prepared files recorded for the commit. The committer reuses
its commit identity across attempts within the same call. When publication is uncertain, the
files remain available so a retry can determine whether the snapshot already committed.
Refresh returns the applied source snapshot ID when the target already has that checkpoint.

Keep `L` and the intervening source snapshots available for incremental refresh. Missing
history, an incompatible schema or option change, or a new definition version triggers a rebuild
from `H`. Java callers managing source retention with `ConsumerManager` can advance their
consumer after publishing the target snapshot.

On catalogs that publish snapshots by filesystem rename, pause refresh and concurrent writers
during destructive rollback or branch replacement. When multiple JVMs share a local warehouse,
serialize writers or use a catalog with commit locking or atomic compare-and-set.

## Java API

`DataEvolutionMaterializedTableRefresh` takes the source and target tables, the referenced
top-level input columns in order, a definition version, and a projection function. The function
returns fields in target schema order with `source_row_id` omitted, since refresh fills it.
Return `null` to filter a source row. Change the definition version when the filter or projection
changes.

```java
DataEvolutionMaterializedTableRefresh refresh =
        new DataEvolutionMaterializedTableRefresh(
                source, target, Arrays.asList("payload", "clip_id"), "poses-v1", projection);
long sourceSnapshotId = refresh.refresh();
```

See the [Java refresher](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/table/materialized/DataEvolutionMaterializedTableRefresh.java)
and its [integration tests](https://github.com/apache/paimon/blob/master/paimon-core/src/test/java/org/apache/paimon/table/materialized/DataEvolutionMaterializedTableRefreshTest.java).
