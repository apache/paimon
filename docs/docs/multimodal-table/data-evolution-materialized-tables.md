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

A materialized table stores the results of a deterministic query over
[Data Evolution](./data-evolution) source tables. For example, queries can read a typed
`pose_200 ARRAY<FLOAT>` column and its query keys from the target after a refresh extracts that
array from the source `VARIANT` payload.

Use a separate Data Evolution target with `file.format=row`, `bucket=-1`, row tracking, and
deletion vectors. A single-source projection can store the source `_ROW_ID` in a
`source_row_id BIGINT` column for direct lookup by source row ID. If the target contains only
the SELECT output, Spark applies the difference in copies of each projected row. The target
allocates its own internal `_ROW_ID` in both cases.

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
| Overwrite, partition drop, or truncate | Include the added and removed ranges. |
| Deletion-vector change | Compare adjacent snapshots. For a shared anchor file, translate changed positions to source row IDs. When anchors or ranges change, include the affected old and new ranges. |
| Ordinary Data Evolution compaction, manifest compaction, statistics, and index maintenance | Advance the checkpoint when row identity, visible values, and deletions are preserved. Read affected ranges for file rewrites that may change results. |
| Row-ID reassignment, range sort that assigns new IDs, or missing or incompatible source history | Rebuild the target from `H`. |

The planner binds dependencies by top-level schema field ID. It follows required output columns
through Spark projections and includes fields used by filters, joins, grouping and windows.
The planner interprets `writeCols` using the file's write schema, accounting for renamed columns,
omitted metadata, and nested writes. An update to any nested field of a referenced top-level
column selects the file range. A file range may cover more rows than the update changed. See the
[Data Evolution file layout](./data-evolution-file-layout) and the
[global index refresh planner](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/globalindex/DataEvolutionGlobalIndexRefreshPlanner.java).

`APPEND` commits can add rows or write new column files for existing rows. A deletion-vector-only
change can leave the data files identical across two snapshots. The planner reads the delta
manifests with `ManifestList.readDeltaManifests` and the index metadata with `IndexFileHandler`
so it can account for both file changes and changes to row visibility. It uses the partitions
from the changed index entries to locate the old and new anchor files. An unresolved anchor uses
a file-name-only lookup.

`reassign_row_id` can replace base manifests with an empty delta manifest. The planner checks
the snapshot marker from `SerializationAssignment.planFile` and rebuilds when new row-ID
allocations cannot be explained by ordinary appends. For the effects of other maintenance
operations on row IDs, see [Data Evolution Maintenance](./data-evolution-maintenance#compaction-and-row-id-lifetime).

## Compute Target Changes

Refresh uses `ReadBuilder.withReadType` and `withRowRanges` to read only the source row ID and
referenced columns at `H`. It matches the candidate IDs to `source_row_id` in the target to find
the previous projected values and the anchor file and position for any deletion. Newly allocated
source IDs can skip the target lookup. Target lookups filter the returned rows by the exact ranges.

Spark query refresh pushes candidate `_ROW_ID` ranges into Data Evolution scans. For Spark source
scans and target lookups by `source_row_id`, refresh merges across the smallest gaps when the
number of ranges exceeds the predicate limit. Larger unchanged regions stay eligible for pruning.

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

## Refresh Joins

Spark 4.1 can refresh inner, left outer, right outer, full outer, left semi, and left anti joins
over Data Evolution inputs. Each refresh pins one snapshot per source table. The stored result
corresponds to running the SELECT on those snapshots.

When refresh scopes a join by equality keys, it reads old and new key tuples from affected rows.
The tuple contains the eligible column equalities from the join condition. Spark matches the
complete tuple to limit the input and evaluates the original join condition, including `=`,
`<=>`, and additional predicates. Small key sets can also use column predicates to prune files.
Timestamp keys use Spark matching at microsecond precision, including when the source retains
nanoseconds.
For a single equality between direct table inputs, refresh first probes the keys within the
affected row-ID ranges. When the upper bound is exceeded, it uses distributed matching.

To replace target rows by key, project the key components in the SELECT. The optional
`source_join_key` target column can supply the first component. For a full outer join, project
the coalesced value from both sides for each component. Direct replacement uses small key
sets and all components in the target.

Refresh inlines nonrecursive CTEs and uses Spark's predicate subquery rewrites. Equi-joins from
`EXISTS`, `IN` and `NOT EXISTS` can participate in incremental refresh. Uncorrelated,
single-column `NOT IN` can also refresh incrementally when Spark rewrites it to a null-aware
anti join on an eligible key.

For right-side key changes, refresh can prune both sides when the right input is nonempty
and NULL-free at both snapshots. It matches large sets of changed keys in Spark without
collecting the full set on the driver. A change in whether the right input is empty also
affects NULL left keys. The first right-side NULL or removal of the last right-side NULL
can affect every left key. Refresh substitutes an empty result for the snapshot where the
right input contains a NULL. At the other snapshot, it uses an ordinary equality anti join
and excludes NULL left keys if the right input has rows. If the right input is empty, all
left rows pass. For a top-level `NOT IN` with optional projections and filters, refresh
publishes an empty static overwrite on the first right NULL. After the last right NULL
disappears, it writes the newly visible result directly. Nested queries preserve the other
branches and apply the difference in output copies.

When the right membership stays unchanged, refresh tests right-side NULL presence and emptiness.
For a nonempty, NULL-free right input, an equality anti join can look up only the changed left
keys. A right-side key that still has an unchanged copy does not affect left rows. The same
first-copy and last-copy rule applies to pure equality semi and anti joins when the left input
stays unchanged.

When the SELECT omits key components or the key set is large, Spark compares the previous
and current projections for affected tuples or row pairs and applies the change in copies of
each output row. This also supports inner joins with non-equality conditions. Outer, semi, and
anti joins require an eligible equality key to find all affected matches and unmatched rows.
`UNION ALL` can combine eligible SELECT branches, and refresh accounts for copies of the
same output across branches.

For projected-value refresh of a two-input inner join, affected row-ID ranges can be evaluated
as two disjoint joins. Spark joins the affected left rows with the right
input, then joins the affected right rows with the remaining left rows. For an equality join,
each branch uses its own changed keys to prune its opposite input. With fragmented changes,
the key lookup uses the same coalesced row-ID ranges as the joins. When all affected rows
were allocated after the previous refresh, refresh writes only new pairs. For small updates, it can apply pair changes
even when the target projects the join keys. Larger updates with all join keys projected can
still use key replacement.

When only the preserved input changes in a left or right outer, left semi, or left anti join,
refresh can evaluate those changed rows with matching keys from the stable input.

For a top-level full outer join over two direct sources with only column equalities, refresh
can evaluate changed matching pairs and the unmatched outputs of changed rows separately.
It reads unchanged rows for null extension only when their peer key gains a first match or
loses its last match. The same summary of changed keys drives the peer lookups and the
first and last match checks. A key with a NULL in an ordinary equality component produces
an unmatched row without a peer lookup. The changed branches are combined before comparing
projected row copies, so a matching pair can replace an unchanged projected orphan without
a rewrite.

For a two-input inner join, add `source_left_row_id BIGINT` and `source_right_row_id BIGINT`
to retain source lineage in the target. For small candidate sets, Paimon compares referenced
values at the previous and current snapshots to identify changed rows inside each candidate
range. Spark joins changed left rows with the current right input, then changed right rows
with the remaining current left rows. Refresh uses the stored source row IDs to delete old
matches involving either set of changed rows. An equality key can prune the other side of
each join. For large candidate sets, Spark compares the affected output at the two pinned
versions, including both source IDs. This keeps unchanged pairs at a hot key and preserves
the multiplicity of matching rows.

## Apply Projected Row Changes

Refresh matches negative changes to visible rows at the pinned target snapshot. For up to
128 distinct output values to delete, it can use output-value predicates to prune target
partitions and row-ID groups when file statistics permit. Small composite predicates can
preserve whole tuples to avoid scanning unrelated key combinations. Each match still compares
the complete projected row.

For larger sets of values, Spark scans the target splits in parallel and matches the encoded rows
in a distributed join. If the deletions span at most 128 target partitions, refresh plans splits
only for the affected complete partition tuples, including partition keys with NULL values.
Wider changes use an unrestricted target scan. Spark selects the required number of visible
copies of each value in target row-ID order and builds a compressed deletion vector per affected
anchor file. The driver receives the vectors and verifies their total cardinality before
publishing them with any new ROW files and the source snapshot IDs. If there are too few
visible copies to match the
requested deletions, refresh rebuilds from the pinned source snapshots.

## Refresh Row Expansion

Spark refreshes row-local built-in generators such as `EXPLODE`, `POSEXPLODE`, `INLINE`,
`JSON_TUPLE`, and `STACK` in the SELECT or a `LATERAL VIEW`. Inner and cross `LATERAL` joins
with row-local table functions can use the same refresh, including `VARIANT_EXPLODE` and
`VARIANT_EXPLODE_OUTER`. Spark evaluates generators on affected input rows at both snapshots
and applies the difference in output copies. Outer generators retain the Spark behavior for
empty or NULL collections. `UNPIVOT` uses the same row-local refresh and respects the query's
NULL filter.

## Refresh Distinct Results

`SELECT DISTINCT` and `UNION DISTINCT` can refresh incrementally over eligible input plans.
Refresh finds keys that occur on only one side of the changes and probes the unchanged input
for other copies. It adds the first copy or removes the last copy of each key. This also
handles keys containing `NULL` and copies moving between `UNION DISTINCT` branches.
Distinct subqueries can also supply changed rows to eligible outer queries. The refresh
scopes the subquery by the complete distinct tuple at both snapshots.

## Refresh Set Operations

`INTERSECT` and `EXCEPT`, with `DISTINCT` or `ALL`, use the complete tuple from each
operand, including fields omitted by an outer projection. When all comparison fields are
boolean, integer, date, decimal, timestamp, or binary-collated string types, refresh finds tuples
whose copy count changed in either operand. Spark evaluates the set operation for those tuples at
both pinned versions and refresh applies the difference in output copies. Tuples containing
`NULL` follow Spark set semantics. Small tuple sets can use value predicates to prune
source files, and larger sets use distributed joins. Other Spark-supported comparison types
use full refresh.

## Refresh Aggregations and Windows

For a `GROUP BY` or partitioned window, refresh finds affected keys at the previous and
current source snapshots and evaluates the input rows belonging to those groups or partitions.
Affected rows can propagate from these operators through projections, filters, `UNION ALL`,
and eligible joins and aggregations. For example, refresh can maintain a scalar aggregate over
a grouped query with `HAVING`, or a join over filtered window results from a CTE.
Grouping and partition expressions use the same key types as incremental set operations.

Small key sets can use value predicates to prune source files. Larger key sets stay in Spark
for distributed matching. For a top-level operator with a small key set and all keys in the SELECT,
refresh replaces the target rows for those keys with results from the current snapshot. With a
larger key set or an omitted key, refresh compares the projected rows from both snapshots and
applies the difference in output copies. The target schema follows the SELECT output.

Spark evaluates the original grouped aggregate functions, including `COUNT`, `SUM`, `AVG`,
`MIN`, `MAX`, and `COUNT(DISTINCT ...)`. Refresh handles group moves, removals, null keys, and
changes to `HAVING` or window filters.

When a top-level grouped query projects every grouping key and an unfiltered `COUNT(*)`,
refresh can add signed count contributions directly to the values in the pinned target.
A count over non-null expressions can also supply the unfiltered row count.
A group disappears when its row count reaches zero. When all contributions cancel, the refresh
can advance the cursor without reading target rows. For a single source, the same path supports
`SUM` over byte, short, and int inputs when the matching non-null count is projected. It can
also derive `AVG` from a matching projected sum and count. When the sum is omitted, refresh
can recover an integer sum from the previous average and its matching count. This requires
the row-ID bound and argument type to keep the sum of input magnitudes at or below 2^50, so
rounding the product recovers the sum exactly. Matching counts and sums must use the same
aggregate input and `FILTER`.

For a projection or filter over one source with only new rows, refresh can merge grouped
`COUNT`, exact integral `SUM`, and supported `MIN` and `MAX` results with the previous target
values. This uses the projected grouping keys and works without a projected row count. A newly
added group can have NULL sums or extrema and a zero count. Updates and deletes can require
recomputing an extremum for the affected group. For small updates, refresh can compare group
presence and exact `COUNT`, `SUM`, and `AVG` statistics on just the changed rows before
recomputing groups. It skips groups whose contributions cancel even when the target omits
the grouping key or aggregate state. Aggregates required by `HAVING` participate in the
comparison.

`GROUPING SETS`, `ROLLUP`, and `CUBE` expand each changed row into the relevant detail and
subtotal groups. Spark uses the grouping ID to distinguish a subtotal NULL from a source NULL,
including when the SELECT omits that ID. A top-level aggregation with one empty grouping set
and supported scalar aggregate functions maintains the grand total in the target snapshot's
scalar state. The other groups use their affected keys. Refresh reconciles copies across the
total and detail results, including when their projections are identical. If the input becomes
empty, the total disappears along with the detail groups. A key common to all detail levels
can also prune source files before Spark expands the grouping sets.
Grouped `PIVOT` with an explicit value list can refresh affected groups through Spark's
analyzed aggregate plan.

Scalar `COUNT`, `SUM`, and `AVG` can subtract the old contributions and add the new ones.
Incremental `SUM` and `AVG` require non-distinct calls over integral or decimal expressions.
For `MIN` and `MAX`, refresh combines the previous extremum with the new contributions. If
the previous extremum may have been removed, refresh checks for a surviving copy. When the
last copy is gone, it searches the unaffected input for a replacement that can beat the
new candidate. Missing extrema over the same expression and filter share the replacement scan.
That search can still read a large part of the source when no candidate or file pruning is available.

For a scalar `COUNT(*)` over two direct inputs with a pure equality inner join, refresh can
combine signed key counts with matching counts from the peer snapshot. This avoids expanding
the matching row pairs. Both ordinary and NULL-safe equalities can participate in composite keys.

`COUNT(DISTINCT ...)` compares the non-null keys in the old and new contributions. It
checks keys present on only one side for a matching copy in the unaffected input. The count
changes when a key first appears or its last copy disappears. This works for single values
and tuples. Small key sets can use value predicates, and larger sets use a distributed join.

The first refresh initializes the scalar state. The accumulators and source snapshot IDs
are published in the same target snapshot, including when the aggregate result does not
change. Refresh also handles changes to a scalar `HAVING` result.

Without `PARTITION BY`, a `ROWS` frame whose lower and upper bounds are both the current row
can use the affected row-ID ranges. This covers ordinary aggregate window functions,
`NTH_VALUE` in a single-row frame, and zero-offset `LEAD` and `LAG`. For `RANGE BETWEEN
CURRENT ROW AND CURRENT ROW`, `COUNT` and eligible `MIN` and `MAX` functions can refresh the
old and new peer groups using the complete `ORDER BY` tuple. This includes peers with NULL
keys. A row that moves between peer groups affects both groups.

A bounded `RANGE` frame ordered by one `INT` or `BIGINT` column can also refresh locally.
For each changed key, refresh finds the rows whose frames can include that key. It reads
the key ranges needed to evaluate those rows at both snapshots. This supports `COUNT`,
eligible `MIN` and `MAX`, and `SUM` over byte, short, and int inputs. NULL keys use their
peer group. A wider set of changed keys or possible overflow in Spark's frame bounds uses
full refresh.

For bounded `ROWS` frames on one `INT` or `BIGINT` sort column, refresh looks up the nearest
rows around each changed key in both snapshots. It uses those positions to find affected
output keys and to read the frame context for each snapshot. This supports the aggregate
functions above, `FIRST_VALUE`, `LAST_VALUE`, and `NTH_VALUE`. Each frame bound can be at most
128 rows from the current row. Tied sort keys in the context, changed NULL keys, or an unproven
window boundary trigger a full refresh.

A global `ROW_NUMBER() <= K` filter can advance the checkpoint when the target includes the
rank and every supported sort key, rank K exists, and all changed rows sort strictly after
that row in both snapshots. When a change touches the prefix, refresh reranks the rows at or
before the previous cutoff if that range still contains K rows. If it is short, a key-only scan
finds the replacement cutoff before refresh reads the full result columns in that range. When
fewer than K rows exist, all rows belong to the result. Refresh compares against the stored
target rows at the previous snapshot, which also handles different choices among tied rows.

These bounded global frame and rank-prefix strategies use full refresh over grouped input or
input that itself contains a window.

First refresh and missing or incompatible source history trigger a full rebuild from the pinned
inputs. Supported queries without an eligible incremental plan use full refresh. Examples
include other global rankings, unsupported window frames, scalar aggregates with
unsupported functions or input types, and scalar sums outside the range where incremental
arithmetic preserves Spark's results.
A metadata-only advance can record a new input version when no rows are affected.

## Publishing and Recovery

The target snapshot records the applied source snapshot IDs in `refreshState.sourceSnapshots`.
The map uses `<table identity>@<branch>` as its key. Each refresh uses those versions as the
starting point `L` for the corresponding inputs. Existing single-source checkpoints resume from
the previous snapshot property and use `refreshState` on the next publication. Use fixed sources,
projection, and read options for each target. Create a new target for a different source or query.
Refresh expects the source and target snapshot histories to advance monotonically.

The target submits new ROW files and deletion-vector index changes as `DataIncrement` messages.
Refresh decodes the prior deletion-vector index entries for the partitions it modifies.
`BaseAppendDeleteFileMaintainer` prepares the deletion vectors, and
`CommitMessageImpl.withCheckFromSnapshot` sets their conflict-check baseline. The
`ManifestCommittable` publishes those changes with the refresh state.

A checkpoint-only advance creates a metadata-only commit. Compaction and index maintenance carry
the checkpoint forward when they preserve visible rows. Repairing a target by dropping missing
manifests clears its checkpoint and triggers a rebuild on the next refresh.

Each refresh checks that the target snapshot and persisted schema still match the versions used
to plan the write. Retry a `ConcurrentModificationException` by running refresh again. A failure
before publication cleans up the prepared files recorded for the commit. The committer reuses
its commit identity across attempts within the same call. When publication is uncertain, the
files remain available so a retry can determine whether the snapshot already committed.
Refresh skips publication when the target already has the same source snapshot IDs.

Keep `L` and the intervening source snapshots available for incremental refresh. Missing
history, row-ID reassignment, or a source schema change between snapshots triggers a rebuild
from `H`. Java callers managing source retention with `ConsumerManager` can advance their
consumer after publishing the target snapshot.

When multiple JVMs share a local warehouse, serialize writers or use a catalog with commit
locking or atomic compare-and-set.

## Java API

`DataEvolutionMaterializedTableRefresh` takes the source and target tables, the referenced
top-level input columns in order, and a projection function. The function returns fields in
target schema order with `source_row_id` omitted, since refresh fills it. Return `null` to filter
a source row. After a schema change, reload the affected table from its catalog before refreshing.

```java
DataEvolutionMaterializedTableRefresh refresh =
        new DataEvolutionMaterializedTableRefresh(
                source, target, Arrays.asList("payload", "clip_id"), projection);
long sourceSnapshotId = refresh.refresh();
```

See the [Java refresher](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/table/materialized/DataEvolutionMaterializedTableRefresh.java)
and its [integration tests](https://github.com/apache/paimon/blob/master/paimon-core/src/test/java/org/apache/paimon/table/materialized/DataEvolutionMaterializedTableRefreshTest.java).
