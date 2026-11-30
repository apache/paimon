---
title: "Consumers, Views, and Functions"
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

# Consumers, Views, and Functions

Manage consumer positions, partition completion, view dialects, ROW materializations, and stored functions.
See [Streaming Recovery](../streaming-recovery), [SQL Functions](../sql-functions), and
[Views](../../concepts/views) for the corresponding feature guides.

For catalog selection and invocation syntax, see [Procedures](../procedures).

## reset_consumer

Reset or delete consumer.

**Arguments**

- `table` (`STRING`, required): the target table identifier.
- `consumerId` (`STRING`, required): consumer to be reset or deleted.
- `nextSnapshotId` (`BIGINT`, optional): the new next snapshot id of the consumer.

```sql
-- reset the new next snapshot id in the consumer
CALL sys.reset_consumer(table => 'default.T', consumerId => 'myid', nextSnapshotId => 10);

-- delete consumer
CALL sys.reset_consumer(table => 'default.T', consumerId => 'myid');
```

## clear_consumers

Clear consumers.

**Arguments**

- `table` (`STRING`, required): the target table identifier.
- `includingConsumers` (`STRING`, optional): consumers to be cleared.
- `excludingConsumers` (`STRING`, optional): consumers which not to be cleared.

```sql
-- clear all consumers in the table
CALL sys.clear_consumers(table => 'default.T');

-- clear some consumers in the table (accept regular expression)
CALL sys.clear_consumers(table => 'default.T', includingConsumers => 'myid.*');

-- clear all consumers except excludingConsumers in the table (accept regular expression)
CALL sys.clear_consumers(
  table => 'default.T',
  includingConsumers => '',
  excludingConsumers => 'myid1.*'
);

-- clear all consumers with includingConsumers and excludingConsumers (accept regular expression)
CALL sys.clear_consumers(
  table => 'default.T',
  includingConsumers => 'myid.*',
  excludingConsumers => 'myid1.*'
);
```

## mark_partition_done

Mark partitions as done.

**Arguments**

- `table` (`STRING`, required): the target table identifier.
- `partitions` (`STRING`, required): partitions need to be mark done, If you specify multiple partitions, delimiter is ';'.

```sql
-- mark single partition done
CALL sys.mark_partition_done(table => 'default.T', partitions => 'day=2024-07-01');

-- mark multiple partitions done
CALL sys.mark_partition_done(table => 'default.T', partitions => 'day=2024-07-01;day=2024-07-02');
```

## alter_view_dialect

Alter view dialect.

**Arguments**

- `view` (`STRING`, required): the target view identifier.
- `action` (`STRING`, required): define change action like: add, update, drop.
- `engine` (`STRING`, optional): when engine which is not spark need define it.
- `query` (`STRING`, optional): query for the dialect when action is add and update it couldn't be empty.

```sql
-- add dialect in the view
CALL sys.alter_view_dialect('view_identifier', 'add', 'spark', 'query');

CALL sys.alter_view_dialect(`view` => 'view_identifier', `action` => 'add', `query` => 'query');

-- update dialect in the view
CALL sys.alter_view_dialect('view_identifier', 'update', 'spark', 'query');

CALL sys.alter_view_dialect(`view` => 'view_identifier', `action` => 'update', `query` => 'query');

-- drop dialect in the view
CALL sys.alter_view_dialect('view_identifier', 'drop', 'spark');

CALL sys.alter_view_dialect(`view` => 'view_identifier', `action` => 'drop');
```

## refresh_materialized_table

Refresh a ROW materialization of a Paimon Data Evolution query. The first call populates the
target. Later calls use the target's snapshot state to refresh source appends, partial-column
updates, overwrites, and deletion-vector changes. For a single source, the procedure returns the
applied `source_snapshot_id` as a `BIGINT` or `0` when the source has no snapshots. With multiple sources,
the column is `NULL` and the applied versions are in `refresh_state.source_snapshots` on the
target's `$snapshots` system table.

The procedure uses Paimon's snapshot refresher to publish the target data and source versions
together. Spark evaluates a single-source projection with a stored source row ID on the driver.
Other projections, joins, aggregations, and windows run as Spark queries over the pinned versions.

Pass the target identifier as the required `table` argument. Create the target as a dedicated Data
Evolution table with deletion vectors and `file.format=row`. For a projection directly over one
source table, `source_row_id BIGINT` is optional. Include it for lookup by source row ID or omit
it to apply changes by projected value and occurrence count. Match the projected target columns
to the names, types, and order of the stored `SELECT` output. Target columns must have no defaults
or generation expressions. The definition supports deterministic Spark built-in expressions and
an optional `WHERE`. A projection with a stored source row ID must be evaluable on one row.
Unqualified source names resolve in the target database. Use physical source columns and native
BLOB data in the definition and target schema. Session variables, SQL variable substitution, and catalog functions
are unsupported.

Spark can incrementally evaluate `UNPIVOT` and row-local built-in generators such as `EXPLODE`
on changed source rows. This includes `LATERAL VIEW` and row-local table functions in inner or
cross `LATERAL` joins, such as `VARIANT_EXPLODE` and `VARIANT_EXPLODE_OUTER`.

Spark 4.1 supports incremental refresh for inner joins and for left outer, right outer, full
outer, left semi, and left anti joins with an eligible equality key. For composite keys, refresh
can match affected tuples across eligible column equalities. To delete by a composite key, expose
all its components in the target. A `source_join_key` column supplies the first component.
Supported key types are boolean, integer, date, decimal, timestamp, and binary-collated string.
Timestamp matching uses Spark microsecond precision. For two direct inner join inputs,
small changes can refresh individual pairs even when the SELECT projects the keys. Each
changed side looks up its own keys in the peer input. When the SELECT omits
key components or the affected key set is large, refresh uses projected row values
and occurrence counts. Small sets of removals can
use output-value predicates to prune target partitions and row-ID groups. For larger sets,
Spark matches projected values against the pinned target in parallel and returns deletion
vectors for the affected files. Refresh can prune the parallel scan by complete target partition
tuples. For target lookup by source row ID in a two-input inner join,
create the target with both
`source_left_row_id BIGINT` and `source_right_row_id BIGINT`. `UNION ALL`, nonrecursive CTEs,
and supported predicate subqueries can participate in the same incremental plans. For
uncorrelated, single-column `NOT IN` on an eligible key, changes to right-side NULL presence
can require evaluating the newly visible left input. A top-level `NOT IN` can use an empty
static overwrite when the first right NULL appears. With stable nonempty, NULL-free right
membership, refresh can look up only the changed left keys. Right-side duplicates that
retain a copy can leave the left input untouched for `NOT IN` and pure equality semi or anti joins.

For `SELECT DISTINCT` and `UNION DISTINCT` over eligible inputs, refresh checks whether a
changed output key still has a copy in the unchanged input. This includes output keys with
`NULL` values. Distinct subqueries can also participate in eligible outer queries.
For `INTERSECT` and `EXCEPT`, including `ALL`, refresh reevaluates complete
tuples whose copy count changed in either input. Incremental set comparison supports boolean,
integer, date, decimal, timestamp, and binary-collated string columns.

For `GROUP BY` with optional `HAVING`, or a window with `PARTITION BY`, the procedure refreshes
only the affected groups or partitions, including results over eligible multiway joins. Grouped
aggregates and partitioned windows can also supply changed rows to eligible outer queries.
`GROUPING SETS`, `ROLLUP`, and `CUBE` include the grouping ID in refresh keys. Grouped `PIVOT`
with explicit values can use the same grouped refresh. For a top-level aggregation with one
empty grouping set, supported grand totals reuse the scalar aggregate state. When
the target SELECT omits a grouping or partition key, or the affected key set is large, the
procedure compares the previous and current projected results and applies the change in copies
of each output row.

An eligible top-level `GROUP BY` that projects all grouping keys and an unfiltered `COUNT(*)`
can apply signed counts to the previous target rows. A single-source query can also reuse
projected sums and non-null counts for integral `SUM` or `AVG` within exact arithmetic bounds.
Scalar `COUNT(*)` over a pure equality inner join can use per-key counts for both sides
to avoid expanding matching pairs.

Pure equality full outer joins over two direct inputs can refresh changed pairs and
unmatched rows when a peer key gains its first match or loses its last match. For grouped
`COUNT`, exact integral `SUM`, and supported `MIN` and `MAX`, append-only changes can reuse
previous values with all grouping keys projected, even when the row count is omitted. A projected
matching count can also recover an omitted integral sum from `AVG` within the rounding bound.
Small updates with identical aggregate contributions can skip recomputing a group, including
when the projection omits its key.

Scalar `COUNT`, `COUNT(DISTINCT ...)`, `MIN`, and `MAX` support incremental refresh. `SUM`
and `AVG` support it for non-distinct calls over integral or decimal inputs with exact
incremental arithmetic. The procedure checks whether an affected distinct value or extremum
still has a copy in the unaffected input. When the last copy of an extremum disappears, it
can scan that input for a replacement. The procedure stores the aggregate state with the
source snapshot IDs in the target snapshot. Without `PARTITION BY`, single-row `ROWS` frames
can refresh affected rows, and `RANGE CURRENT ROW` can refresh affected peer tuples for
`COUNT` and eligible `MIN` and `MAX`. Bounded `RANGE` frames ordered by one `INT` or `BIGINT`
column can reevaluate the affected key ranges with their frame context. This also supports
`SUM` over byte, short, and int inputs. Bounded `ROWS` frames on those sort columns look up
nearby rows with unique non-null sort keys to find the affected output and its frame context.
A global `ROW_NUMBER() <= K` can refresh its prefix if the target projects the rank and every
supported sort key. Refresh uses the previous cutoff to limit the input and looks up a
replacement cutoff if deletions or key moves make the prefix short.
Other global rankings, unsupported window frames, and unsupported scalar aggregates use full refresh
on the pinned snapshots.

Use single-branch source and target tables with full batch scans and no per-user query policies.
Refresh requires scans to fail on lost or corrupt files. Each refresh pins the source data to the
branch head and applies the current source schema.

This Spark 4.1 example assumes `paimon.default.events` is a Data Evolution table with columns
`id INT`, `payload VARIANT`, and `enabled BOOLEAN`.

```sql
CREATE TABLE paimon.default.pose_mv (
  source_row_id BIGINT,
  id INT,
  pose_200 ARRAY<FLOAT>
) TBLPROPERTIES (
  'bucket' = '-1',
  'row-tracking.enabled' = 'true',
  'data-evolution.enabled' = 'true',
  'deletion-vectors.enabled' = 'true',
  'file.format' = 'row',
  'materialized-table.definition-query' =
    'SELECT id, try_variant_get(payload, \'$.pose\', \'array<float>\') AS pose_200
     FROM paimon.default.events WHERE enabled'
);

CALL paimon.sys.refresh_materialized_table(table => 'default.pose_mv');
```

With a second Data Evolution table `paimon.default.annotations` containing `event_id INT` and
`label STRING`, create a join target with the same ROW table options.

```sql
CREATE TABLE paimon.default.event_labels_mv (
  source_join_key INT,
  id INT,
  label STRING
) TBLPROPERTIES (
  'bucket' = '-1',
  'row-tracking.enabled' = 'true',
  'data-evolution.enabled' = 'true',
  'deletion-vectors.enabled' = 'true',
  'file.format' = 'row',
  'materialized-table.definition-query' =
    'SELECT e.id, a.label FROM events e INNER JOIN annotations a ON e.id = a.event_id'
);

CALL paimon.sys.refresh_materialized_table(table => 'default.event_labels_mv');

SELECT snapshot_id, refresh_state.source_snapshots
FROM paimon.default.`event_labels_mv$snapshots`
ORDER BY snapshot_id DESC LIMIT 1;
```

Repeat the same call after upstream commits. Keep the sources and SELECT fixed for a target.
Create a new target for a different definition. Retain each applied source snapshot and the
following snapshots to continue refreshing incrementally. After an external schema
change, run `REFRESH TABLE` on an affected table if Spark still holds its previous schema.

See [Incremental Materialized Tables](../../multimodal-table/data-evolution-materialized-tables)
for change planning, checkpoint recovery, and concurrent-write behavior.

## create_function

Create a function.

**Arguments**

- `function` (`STRING`, required): the target function identifier.
- `inputParams` (`STRING`, required): inputParams of the function.
- `returnParams` (`STRING`, required): returnParams of the function.
- `deterministic` (`BOOLEAN`, optional): Whether the function is deterministic.
- `comment` (`STRING`, optional): The comment for the function.
- `options` (`STRING`, optional): the additional dynamic options of the function.

```sql
CALL sys.create_function(
  `function` => 'function_identifier',
  `inputParams` => '[{"id": 0, "name":"length", "type":"INT"}, {"id": 1, "name":"width", "type":"INT"}]',
  `returnParams` => '[{"id": 0, "name":"area", "type":"BIGINT"}]',
  `deterministic` => true,
  `comment` => 'comment',
  `options` => 'k1=v1,k2=v2'
);
```

## alter_function

Alter a function.

**Arguments**

- `function` (`STRING`, required): the target function identifier.
- `change` (`STRING`, required): change of the function.

```sql
CALL sys.alter_function(
  `function` => 'function_identifier',
  `change` => '{"action" : "addDefinition", "name" : "spark", "definition" : {"type" : "lambda", "definition" : "(Integer length, Integer width) -> { return (long) length * width; }", "language": "JAVA" } }'
);
```

## drop_function

Drop a function.

**Arguments**

- `function` (`STRING`, required): the target function identifier.

```sql
CALL sys.drop_function(`function` => 'function_identifier');
```
