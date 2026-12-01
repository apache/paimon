---
title: "Materialized Views"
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

# Materialized Views

A materialized view stores the results of a query in a Paimon table. Use it to persist
a frequently queried projection, such as values extracted from a VARIANT column.

Use Spark 4.1 with a [Paimon catalog](./catalogs) and the Paimon Spark SQL extensions.
The query uses deterministic Spark built-in expressions over one or more
[Data Evolution tables](../multimodal-table/data-evolution). It can combine projections, filters,
joins, grouping, set operations, row generators, and supported window functions.
Use the current branch head of each source. Unqualified source names resolve in the view's
database. Qualify a source name when it is in another database or catalog.

## Create a materialized view

```sql
CREATE MATERIALIZED VIEW [IF NOT EXISTS] view_name
  [PARTITIONED BY (column_name [, ...])]
  AS query;
```

The statement creates a Data Evolution backing table with `type=materialized-table` and deletion
vectors, then populates it synchronously. The backing table is unpartitioned by default.
Columns in `PARTITIONED BY` must appear in the query output. Source and target partitioning are
independent.
The backing table inherits the catalog's file format. It supports Parquet, ROW, ORC,
and Avro. Paimon uses Parquet by default.
In Spark, the view exposes the columns of the `SELECT`.
Paimon stores the query in the backing table's `materialized-table.definition-query`
property. For an unpartitioned projection of one source with no `WHERE` or `DISTINCT`, the
backing files preserve source row IDs through their `firstRowId` and row count. Deletion vectors
hide positions of deleted source rows. Other query shapes and partitioned backing tables allocate
target row IDs.

```sql
CREATE TABLE paimon.default.events (
  id INT,
  payload VARIANT,
  enabled BOOLEAN
) TBLPROPERTIES (
  'row-tracking.enabled' = 'true',
  'data-evolution.enabled' = 'true',
  'deletion-vectors.enabled' = 'true'
);

INSERT INTO paimon.default.events VALUES
  (1, parse_json('{"pose":[10.5]}'), true),
  (2, parse_json('{"pose":[20.5]}'), true),
  (3, parse_json('{"pose":[30.5]}'), false);

CREATE MATERIALIZED VIEW paimon.default.pose_mv AS
SELECT id, try_variant_get(payload, '$.pose', 'array<float>') AS pose
FROM events
WHERE enabled;

SELECT * FROM paimon.default.pose_mv ORDER BY id;
```

## Refresh a materialized view

```sql
UPDATE paimon.default.events SET enabled = true WHERE id = 3;
DELETE FROM paimon.default.events WHERE id = 2;

REFRESH MATERIALIZED VIEW paimon.default.pose_mv;

SELECT * FROM paimon.default.pose_mv ORDER BY id;
```

Each refresh pins a snapshot of each participating source. Paimon derives changed row-ID
ranges from the saved and current source snapshots, including partial-column updates and
deletion-vector changes. A row-ID-aligned projection rebuilds affected target ranges. Other
queries can compare the affected rows or groups in the two versions and apply changes in
result multiplicity. Spark can compute large deltas and match projected deletions against the
target in parallel.

Paimon commits the refreshed data and each source's snapshot ID, snapshot UUID, and schema
version in the same target snapshot. Supported stateful aggregates also save their accumulator
state there. A refresh with no change to any source position keeps the current target snapshot.
A refresh can rebuild from the pinned current inputs when required history is unavailable, a
source snapshot is replaced, its read schema changes, the incremental plan exceeds a resource
budget, or replay cannot reproduce the previous result exactly.

Run refreshes for a given view one at a time and use the same SQL session settings, such as
the session time zone, for creation and refresh. Use `DROP TABLE` to remove the
materialization. Recreate the view to change its query definition.

## Distinct projections

```sql
CREATE MATERIALIZED VIEW paimon.default.enabled_event_ids AS
SELECT DISTINCT id FROM events WHERE enabled;

REFRESH MATERIALIZED VIEW paimon.default.enabled_event_ids;
```

For a distinct projection over one Data Evolution table, Spark evaluates projected tuples
in the changed row-ID ranges. Paimon inserts a tuple when its first occurrence appears and
removes it when its last occurrence disappears. Spark compares NULL values as equal for this
membership check. When a few changed tuples have physical keys, file statistics can prune the
search for surviving copies. Spark filters the surviving tuples by the candidate keys before
the shuffle. The target rows for unchanged tuples keep their row IDs.

Single-source distinct projections of boolean, integer, date, decimal, and timestamp values
can refresh incrementally. Other types on this path use full Spark evaluation. Compound
distinct queries can keep candidate tuples and survivor checks in distributed Spark plans.

## Join Data Evolution tables

Supported join types include `INNER`, `LEFT OUTER`, `RIGHT OUTER`, `FULL OUTER`,
`LEFT SEMI`, and `LEFT ANTI`. Queries can join multiple tables and use nonrecursive
common table expressions. Equi-joins can use composite keys and null-safe equality
(`<=>`). Inner joins can also use non-equality conditions. The SELECT can omit join
keys, and the result can contain duplicate rows.

With Data Evolution tables named `events` and `annotations`, create and refresh a view as follows.

```sql
CREATE MATERIALIZED VIEW paimon.default.annotated_events AS
SELECT e.id, a.label
FROM events AS e LEFT OUTER JOIN annotations AS a ON e.id = a.event_id
WHERE e.enabled;

REFRESH MATERIALIZED VIEW paimon.default.annotated_events;
```

Spark can evaluate changed inner-join pairs without producing unchanged matches for the same
key. For a full outer join, a first or last match can also add or remove null-extended rows on
the other side. Semi and anti joins can skip work when a changed lookup key retains another
matching row. A source without a snapshot is treated as empty.

Eligible single-source WHERE predicates prune inputs whose columns retain their values in
the join output. Paimon also prunes files by affected keys when file comparisons match Spark
semantics. Spark evaluates the exact WHERE on the join results, including null-extended rows.
Paimon applies the change in multiplicity of each projected row.
SQL predicates such as `EXISTS`, `NOT EXISTS`, `IN`, and `NOT IN` can also use incremental
plans. When the right side of `NOT IN` gains or loses its last NULL, refresh accounts for the
change in which left rows pass the predicate. It can determine when a remaining right NULL
keeps the output empty or clear the target when a NULL first suppresses the entire result.

## Set operations and row generators

Incremental plans can combine `UNION ALL`, `UNION DISTINCT`, `INTERSECT`, and `EXCEPT`,
including `ALL` variants for intersection and difference. Refresh applies Spark's tuple
equality and preserves the number of copies specified by each set operator. `PIVOT`,
`UNPIVOT`, and built-in generators such as `explode`, `inline`, and `variant_explode` can
also participate. A lateral built-in generator can expand each affected row independently.

## Grouped aggregates

`GROUP BY` can use multiple keys or deterministic expressions, including `ROLLUP`, `CUBE`,
and `GROUPING SETS`. Supported aggregate functions include `COUNT`, `SUM`, `AVG`,
`MIN`, `MAX`, and `COUNT(DISTINCT ...)`. A query can use `WHERE`, `HAVING`, and aggregate
`FILTER` clauses. It can omit grouping keys and aggregate state from the SELECT list.

```sql
CREATE MATERIALIZED VIEW paimon.default.event_counts AS
SELECT enabled, COUNT(*) AS events, COUNT(DISTINCT id) AS event_ids
FROM events
GROUP BY enabled;

REFRESH MATERIALIZED VIEW paimon.default.event_counts;
```

Spark can maintain counts and exact numeric measures using changed inputs and available
target values. When it needs to recompute complete groups, it uses the affected keys and,
where possible, key and WHERE predicates that prune unrelated files. For grouping sets with
a grand total, refresh can maintain the total through scalar state while refreshing the
affected detail groups separately.

Refresh can rebuild the view when the required history is unavailable, the read schema changes,
or the affected keys or projected changes exceed the incremental budget. It also rebuilds when
the previous aggregate values cannot be reproduced exactly. Examples include floating-point
`SUM` and `AVG`, and sums whose accumulator can overflow given the source size and value type.

## Scalar aggregates

A scalar aggregate operates on all qualifying rows of its input query. Use
`COUNT`, `COUNT(DISTINCT ...)`, `SUM`, `AVG`, `MIN`, or `MAX`. A query can combine these
aggregates and use `WHERE`, `HAVING`, and aggregate `FILTER` clauses.

```sql
CREATE MATERIALIZED VIEW paimon.default.event_totals AS
SELECT COUNT(*) AS events, SUM(id) AS id_sum, AVG(id) AS average_id
FROM events
WHERE enabled;

REFRESH MATERIALIZED VIEW paimon.default.event_totals;
```

Paimon saves the counts and exact sums needed to refresh `COUNT`, integer `SUM` and
`AVG`, and decimal `SUM`. Refresh subtracts the contributions in the previous snapshot
and adds the contributions in the current snapshot for the changed row-ID ranges.

For `MIN` and `MAX` over boolean, integer, date, decimal, or timestamp values, Paimon saves the current
extremum. A change that removes the current extremum triggers a search for another row with the
same value or the next qualifying value. File statistics can prune files outside the search
bounds for physical columns. When equality cannot prune files, Spark can check for surviving
copies in the same scan that looks for replacement values.

For `COUNT(DISTINCT ...)`, Spark checks whether tuples found only before or only after a change
also occur among unchanged rows. The count follows the resulting membership changes. Tuples
with a NULL argument do not contribute to the count. A small set of fixed-width physical keys
can prune unrelated files. Other candidate key sets stay in Spark's distributed execution.
Replay supports column and literal DISTINCT arguments with ordinary comparisons or boolean
tests in aggregate filters. Queries with computed DISTINCT arguments or other filtered
expressions use full evaluation to preserve Spark's evaluation order.

Paimon commits the source position and aggregate state in the same target snapshot, including
when the projected value stays the same or `HAVING` hides the result.

Paimon rebuilds the scalar result if the read schema changes, the required history is
unavailable, or the accumulator cannot reproduce Spark's result exactly. Floating-point
`SUM` and `AVG` and decimal `AVG` use full evaluation to preserve Spark's arithmetic
and rounding behavior. A query also uses full evaluation if it contains `MIN` or `MAX`
over another input type.

## Windows and Top-K

Refresh can recompute affected window partitions, including queries that omit their
partition keys. Row-local frames and supported `RANGE BETWEEN CURRENT ROW AND CURRENT ROW`
frames can also refresh without partitioning. With a single integral sort key, selected
bounded `ROWS` and `RANGE` frames can refresh by reading the affected sort-key bands and
the neighbors needed to evaluate their frames.

A global `ROW_NUMBER` filtered by a constant upper bound can refresh incrementally when
the query projects the rank and supported sort keys. Refresh can skip changes beyond the
stored cutoff. Changes that affect the prefix, including entries, deletion-vector removals,
and rows tied at the boundary, can recompute the current prefix and compare it with the
stored rows.

Spark can rebuild from the current snapshots when a window shape needs a global scan,
when replay can choose different rows among tied keys, or when the affected keys or frame
context exceed the driver budget. Use an explicit tie breaker in the window's `ORDER BY`
when the order among peers affects the result.
